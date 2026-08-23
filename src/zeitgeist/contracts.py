"""Bronze data contracts: pinned schemas + loud validation for landed data.

Each bronze table has a contract: an exact column set, a per-column type, and the
small set of columns that must never be null. Validation raises ContractError
listing every problem at once, so a contract breach fails loudly at write time
instead of surfacing later as a silent analytics bug.

Nullability is deliberately minimal (one identity column + the timestamps):
GDELT's optional fields (geo coordinates, actor attributes, ...) are legitimately
null in real data, and treating them as required would false-fail real ingestion.
The contract's real value is catching schema drift (column renames, type shifts)
and a missing identity/timestamp, not policing every optional field.
"""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa
from pyarrow import types as pat

from .gdelt import EVENT_COLUMNS, GKG_TOP_COLUMNS
from .rss import RSS_COLUMNS


class ContractError(Exception):
    def __init__(self, table: str, problems: list[str]):
        self.table = table
        self.problems = problems
        super().__init__(
            f"contract violation(s) for {table!r}:\n  - " + "\n  - ".join(problems)
        )


@dataclass(frozen=True)
class Column:
    name: str
    dtype: str  # 'string' | 'timestamp' | 'integer'
    required: bool = False


def _c(name: str, dtype: str, required: bool = False) -> Column:
    return Column(name, dtype, required)


def _events() -> tuple[Column, ...]:
    cols = [_c(n, "string") for n in EVENT_COLUMNS]
    cols[0] = _c(EVENT_COLUMNS[0], "string", required=True)  # globaleventid
    return tuple(cols) + (_c("batch_ts", "timestamp", True), _c("ingested_at", "timestamp", True))


def _gkg() -> tuple[Column, ...]:
    return tuple(_c(n, "string") for n in GKG_TOP_COLUMNS) + (
        _c("batch_ts", "timestamp", True),
        _c("ingested_at", "timestamp", True),
    )


def _rss() -> tuple[Column, ...]:
    # RSS_COLUMNS order is feed_name, link, title, summary, published_utc, author,
    # ingested_at. link + timestamps are the only guaranteed-present columns.
    by_type = {
        "feed_name": "string",
        "link": "string",
        "title": "string",
        "summary": "string",
        "published_utc": "timestamp",
        "author": "string",
        "ingested_at": "timestamp",
    }
    return tuple(
        _c(n, by_type[n], required=n in {"link", "published_utc", "ingested_at"})
        for n in RSS_COLUMNS
    )


def _reddit() -> tuple[Column, ...]:
    # Must mirror reddit.COLUMNS exactly: the writer validates every landed
    # table against this contract, so any column added to the ingester's
    # schema without a contract entry fails the write at ingest time.
    return (
        _c("post_id", "string", True),
        _c("subreddit", "string"),
        _c("title", "string"),
        _c("selftext", "string"),
        _c("author", "string"),
        _c("created_utc", "timestamp", True),
        _c("score", "integer"),
        _c("num_comments", "integer"),
        _c("url", "string"),
        _c("ingested_at", "timestamp", True),
    )


BRONZE_CONTRACTS: dict[str, tuple[Column, ...]] = {
    "gdelt_events": _events(),
    "gkg": _gkg(),
    "rss": _rss(),
    "reddit": _reddit(),
}


def _is_string_type(t: pa.DataType) -> bool:
    return pat.is_string(t) or pat.is_large_string(t)


def _is_timestamp_type(t: pa.DataType) -> bool:
    return pat.is_timestamp(t)


def _is_integer_type(t: pa.DataType) -> bool:
    return pat.is_integer(t)


_TYPE_CHECKS = {
    "string": _is_string_type,
    "timestamp": _is_timestamp_type,
    "integer": _is_integer_type,
}


def validate_bronze_table(table_name: str, table: pa.Table) -> None:
    """Validate a bronze table against its contract; raise ContractError on any breach."""
    contract = BRONZE_CONTRACTS.get(table_name)
    if contract is None:
        # Unregistered tables (e.g. a new bronze table not yet given a contract,
        # or a generic LocalFSWriter use in tests) pass without validation.
        return

    problems: list[str] = []
    expected = [c.name for c in contract]
    actual = table.column_names

    missing = [c.name for c in contract if c.name not in actual]
    extra = [n for n in actual if n not in expected]
    if missing:
        problems.append(f"missing columns: {missing}")
    if extra:
        problems.append(f"unexpected columns: {extra}")

    contract_by_name = {c.name: c for c in contract}
    for name, field in zip(table.schema.names, table.schema.types):
        c = contract_by_name.get(name)
        if c is None:
            continue
        check = _TYPE_CHECKS.get(c.dtype)
        if check is None:
            problems.append(f"{name}: unknown contract dtype {c.dtype!r}")
        elif not check(field):
            problems.append(f"{name}: expected {c.dtype}, got {field}")

    for c in contract:
        # Guard against columns already flagged as missing - table.column() raises
        # KeyError on an absent column and would mask the missing-column report.
        if c.required and c.name in actual:
            nulls = table.column(c.name).null_count
            if nulls:
                problems.append(f"{c.name}: {nulls} nulls (required)")

    if problems:
        raise ContractError(table_name, problems)
