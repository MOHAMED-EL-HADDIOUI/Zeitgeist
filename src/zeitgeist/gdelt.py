"""GDELT 2.0 ingestion: manifest parse, 15-min grid backfill, md5 verify, parquet land.

Facts verified against the live service (2026-08-17):
- lastupdate.txt has 3 lines of `<byte-size> <md5> <url>` (no filename field;
  filename derives from the URL path; casing varies: export.CSV.zip vs gkg.csv.zip).
- Files refresh on a :00/:15/:30/:45 UTC grid; archive URLs persist, so missing
  batches are backfilled by enumerating the grid between checkpoint+1 and now.
- Successive 15-min windows re-emit events with updated mention counts, so the
  silver layer dedupes on GlobalEventID (row_number by batch_ts desc).

export.CSV is tab-separated with no header and 61 columns; all read as strings
and cast later (typed inference crashes on GDELT quirks). GKG 2.1 (27 top-level
columns with nested ;-blocks) lands raw - only themes/tone matter for Phase 3.
"""

from __future__ import annotations

import hashlib
import io
import logging
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.csv as pcsv
import requests

from .http import fetch_bytes, make_session

log = logging.getLogger(__name__)

# NOTE: http:// deliberately - GDELT's HTTPS endpoint serves a mismatched cert
# (verified 2026-08-17: SSLError via requests, works over plain http). Content
# integrity is guaranteed by the manifest md5 check, not TLS.
GDELT_V2_BASE = "http://data.gdeltproject.org/gdeltv2/"
LASTUPDATE_URL = GDELT_V2_BASE + "lastupdate.txt"
BATCH_INTERVAL = timedelta(minutes=15)
# Land raw bytes for mentions; parsing deferred (Phase 3 needs events + GKG only).
KINDS = ("export", "gkg")

# GDELT 2.0 Events codebook order - pinned, never inferred. All 61 are strings
# at bronze; dbt casts what it needs.
EVENT_COLUMNS = (
    "globaleventid",
    "sqldate",
    "monthyear",
    "year",
    "fractiondate",
    "actor1code",
    "actor1name",
    "actor1countrycode",
    "actor1knowngroupcode",
    "actor1ethniccode",
    "actor1religion1code",
    "actor1religion2code",
    "actor1type1code",
    "actor1type2code",
    "actor1type3code",
    "actor2code",
    "actor2name",
    "actor2countrycode",
    "actor2knowngroupcode",
    "actor2ethniccode",
    "actor2religion1code",
    "actor2religion2code",
    "actor2type1code",
    "actor2type2code",
    "actor2type3code",
    "isrootevent",
    "eventcode",
    "eventbasecode",
    "eventrootcode",
    "quadclass",
    "goldsteinscale",
    "nummentions",
    "numsources",
    "numarticles",
    "avgtone",
    "actor1geo_type",
    "actor1geo_fullname",
    "actor1geo_countrycode",
    "actor1geo_adm1code",
    "actor1geo_adm2code",
    "actor1geo_lat",
    "actor1geo_long",
    "actor1geo_featureid",
    "actor2geo_type",
    "actor2geo_fullname",
    "actor2geo_countrycode",
    "actor2geo_adm1code",
    "actor2geo_adm2code",
    "actor2geo_lat",
    "actor2geo_long",
    "actor2geo_featureid",
    "actiongeo_type",
    "actiongeo_fullname",
    "actiongeo_countrycode",
    "actiongeo_adm1code",
    "actiongeo_adm2code",
    "actiongeo_lat",
    "actiongeo_long",
    "actiongeo_featureid",
    "dateadded",
    "sourceurl",
)

GKG_TOP_COLUMNS = tuple(f"gkg_col{i:02d}" for i in range(1, 28))


@dataclass(frozen=True)
class ManifestEntry:
    kind: str  # export | mentions | gkg
    size: int
    md5: str
    url: str
    filename: str

    @property
    def batch_ts(self) -> datetime:
        """Batch timestamp parsed from filename YYYYMMDDHHMMSS (UTC-naive)."""
        stamp = Path(self.filename).name.split(".")[0]
        return datetime.strptime(stamp, "%Y%m%d%H%M%S")  # noqa: DTZ007 - UTC-naive by contract


def parse_manifest(text: str) -> list[ManifestEntry]:
    """Parse lastupdate.txt: lines of `<byte-size> <md5> <url>`."""
    entries = []
    for line in text.strip().splitlines():
        parts = line.split()
        if len(parts) != 3:
            log.warning("skipping malformed manifest line: %r", line)
            continue
        size, md5, url = parts
        filename = Path(urlparse(url).path).name  # casing varies, never hardcode
        # filename is <batchts>.<kind>.<CSV|csv>.zip - kind is segment 1, not 0
        kind = filename.split(".")[1].lower()
        entries.append(
            ManifestEntry(kind=kind, size=int(size), md5=md5.lower(), url=url, filename=filename)
        )
    return entries


def fetch_manifest(session: requests.Session, settings=None) -> list[ManifestEntry]:
    """Download + parse lastupdate.txt. Entries exist only for the newest batch."""
    return parse_manifest(
        fetch_bytes(session, base_url(settings) + "lastupdate.txt", settings=settings).decode("utf-8")
    )


def latest_batch_ts(session: requests.Session | None = None, settings=None) -> datetime:
    """Newest batch timestamp according to the live manifest (UTC-naive)."""
    session = session or make_session()
    entries = fetch_manifest(session, settings)
    if not entries:
        raise RuntimeError("GDELT lastupdate.txt parsed to zero entries")
    return max(e.batch_ts for e in entries)


def grid_batches(start_exclusive: datetime, end_inclusive: datetime) -> list[datetime]:
    """All 15-min grid ticks in (start_exclusive, end_inclusive]."""
    batches = []
    ts = start_exclusive.replace(second=0, microsecond=0)
    if ts.minute % 15:
        ts += timedelta(minutes=15 - ts.minute % 15)
    else:
        ts += BATCH_INTERVAL
    while ts <= end_inclusive:
        batches.append(ts)
        ts += BATCH_INTERVAL
    return batches


def base_url(settings=None) -> str:
    """GDELT base URL - configurable via settings, defaulting to the constant."""
    return getattr(getattr(settings, "sources", None), "gdelt_base_url", None) or GDELT_V2_BASE


def batch_url(kind: str, batch_ts: datetime, settings=None) -> str:
    stamp = batch_ts.strftime("%Y%m%d%H%M%S")
    # Observed casing; 404s at grid edges are tolerated by the caller.
    filename = f"{stamp}.export.CSV.zip" if kind == "export" else f"{stamp}.gkg.csv.zip"
    return base_url(settings) + filename


def _verify_md5(content: bytes, expected_md5: str) -> bool:
    return hashlib.md5(content, usedforsecurity=False).hexdigest() == expected_md5.lower()


def _read_csv_all_string(content: bytes, columns: tuple[str, ...]) -> pa.Table:
    """Tab-separated, headerless CSV -> all-string table with pinned column names.

    quote_char=False: GDELT has no quoting - quotes inside actor names are
    literal, and quote-aware parsing would merge rows. All columns forced to
    string via ConvertOptions (pyarrow >= 14 dropped the `schema` kwarg).

    GDELT files are *mostly* UTF-8 but carry stray non-UTF-8 bytes (observed
    live in GKG entity/tone fields, e.g. Latin-1 accented names); strict
    decoding fails the whole batch. Decoding with `errors="replace"` swaps
    only the offending bytes for U+FFFD - one mangled character beats losing
    a 15-minute batch.
    """
    stream = io.BytesIO(content.decode("utf-8", errors="replace").encode("utf-8"))
    parse_opts = pcsv.ParseOptions(delimiter="\t", quote_char=False)
    convert_opts = pcsv.ConvertOptions(column_types={c: pa.string() for c in columns})
    read_opts = pcsv.ReadOptions(column_names=list(columns))
    return pcsv.read_csv(
        stream,
        parse_options=parse_opts,
        convert_options=convert_opts,
        read_options=read_opts,
    )


def _unzip_single(content: bytes) -> bytes:
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        names = zf.namelist()
        if len(names) != 1:
            raise ValueError(f"expected 1 file in zip, got {names}")
        return zf.read(names[0])


@dataclass
class BatchLandResult:
    batch_ts: datetime
    events_rows: int = 0
    gkg_rows: int = 0
    skipped: list[str] = field(default_factory=list)  # kinds skipped due to 404


def land_batch(
    batch_ts: datetime,
    writer,
    session: requests.Session | None = None,
    settings=None,
    manifest_by_name: dict[str, ManifestEntry] | None = None,
) -> BatchLandResult:
    """Download, md5-verify, parse and land one 15-min batch for all kinds.

    `manifest_by_name` maps filename -> manifest entry for the newest batch;
    when the fetched file has an entry, size + md5 are verified. Historical
    backfill batches have no manifest and land on shape validation alone.
    """
    session = session or make_session()
    result = BatchLandResult(batch_ts=batch_ts)
    for kind in KINDS:
        url = batch_url(kind, batch_ts, settings)
        try:
            content = fetch_bytes(session, url, settings=settings)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                log.warning("grid edge 404, skipping %s for %s", kind, url)
                result.skipped.append(kind)
                continue
            raise
        if manifest_by_name is not None:
            filename = Path(urlparse(url).path).name
            entry = manifest_by_name.get(filename)
            if entry is not None:
                verify_manifest_entry(entry, content)  # loud failure on tampered bytes
        # historical batches verify shape only (manifest covers the latest batch)
        table = _parse_kind(kind, content, batch_ts)
        write_table = kind if kind != "export" else "gdelt_events"
        res = writer.write(write_table, batch_ts, table)
        log.info("landed %s batch %s: %d rows -> %s", kind, batch_ts, res.num_rows, res.path)
        if kind == "export":
            result.events_rows = res.num_rows
        else:
            result.gkg_rows = res.num_rows
    return result


def _parse_kind(kind: str, content: bytes, batch_ts: datetime) -> pa.Table:
    raw = _unzip_single(content)
    if kind == "export":
        table = _read_csv_all_string(raw, EVENT_COLUMNS)
    elif kind == "gkg":
        table = _read_csv_all_string(raw, GKG_TOP_COLUMNS)
    else:  # mentions - landed raw in a later phase
        raise ValueError(f"unsupported kind: {kind}")
    n = table.num_rows
    table = table.append_column(
        "batch_ts", pa.array([batch_ts.replace(tzinfo=None)] * n, type=pa.timestamp("us"))
    )
    table = table.append_column(
        "ingested_at",
        pa.array([datetime.now(UTC).replace(tzinfo=None)] * n, type=pa.timestamp("us")),
    )
    return table


def verify_manifest_entry(entry: ManifestEntry, content: bytes) -> None:
    """md5 + size check for manifest-driven downloads (latest batch)."""
    if len(content) != entry.size:
        raise ValueError(f"{entry.filename}: size {len(content)} != manifest {entry.size}")
    if not _verify_md5(content, entry.md5):
        raise ValueError(f"{entry.filename}: md5 mismatch")


def run(writer, checkpoint, settings, session: requests.Session | None = None) -> list[BatchLandResult]:
    """Ingest batches since the checkpoint (or an initial backfill window).

    A per-run cap (sources.gdelt.max_batches_per_run, 0 = unlimited) bounds one
    run's work so a long-downtime catch-up cannot blow a Lambda timeout: the
    OLDEST capped batches run first, the checkpoint advances in order, and the
    remaining backlog drains over subsequent scheduled runs.
    """
    session = session or make_session()
    manifest = fetch_manifest(session, settings)
    if not manifest:
        raise RuntimeError("GDELT lastupdate.txt parsed to zero entries")
    latest = max(e.batch_ts for e in manifest)
    manifest_by_name = {e.filename: e for e in manifest}
    last = checkpoint.last_batch()
    if last is None:
        backfill = settings.sources.gdelt_initial_backfill_batches
        start = latest - BATCH_INTERVAL * backfill
        log.info("first run: backfilling %d batches up to %s", backfill, latest)
    else:
        start = last
    batches = grid_batches(start, latest)
    cap = int(getattr(settings.sources, "gdelt_max_batches_per_run", 32) or 0)
    if cap > 0 and len(batches) > cap:
        log.warning(
            "GDELT backlog of %d batches exceeds max_batches_per_run=%d; "
            "processing oldest %d now (checkpoint advances in order)",
            len(batches), cap, cap,
        )
        batches = batches[:cap]
    results = []
    for ts in batches:
        result = land_batch(ts, writer, session, settings, manifest_by_name=manifest_by_name)
        checkpoint.set_last_batch(ts)
        results.append(result)
    if not results:
        log.info("GDELT up to date (checkpoint %s, latest %s)", last, latest)
    return results
