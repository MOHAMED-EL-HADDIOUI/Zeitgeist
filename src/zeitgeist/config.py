"""Settings resolution: config/settings.yaml (optional) plus environment overrides.

Design notes:
- settings.yaml is OPTIONAL. Lambda cold starts (functions/) ship only the
  `zeitgeist` package, not the repo's config/ dir, so every field must resolve
  to a sane default from env alone.
- Env vars override yaml, which overrides built-in defaults.
- No developer-specific absolute paths in code: the data dir defaults to
  `~/.zeitgeist-data` (portable); this dev box's OneDrive-avoiding
  `C:/Users/asus/zeitgeist-data` comes from `.env`, not from here.
- startup validation raises ConfigError with every problem at once, so a bad
  config fails loudly with actionable diagnostics instead of a mid-run surprise.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]

ENVIRONMENTS = ("local", "test", "prod")
VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
GDELT_BASE_URL = "http://data.gdeltproject.org/gdeltv2/"


class ConfigError(Exception):
    """Configuration is invalid. ``errors`` lists every problem found."""

    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("\n  - " + "\n  - ".join(errors))


@dataclass(frozen=True)
class HttpSettings:
    """Retry/timeout policy shared by every fetcher (see http.py)."""

    timeout: float = 30.0
    retries: int = 4
    backoff_min: float = 1.0
    backoff_max: float = 20.0
    jitter: bool = True


@dataclass(frozen=True)
class AwsSettings:
    """Cloud target. Inert locally; consumed by S3Writer / dbt-athena / Terraform."""

    region: str = "us-east-1"
    s3_bucket: str = ""
    s3_endpoint_url: str | None = None
    athena_staging: str = "s3://zeitgeist-athena-staging/"
    athena_database: str = "awsdatacatalog"


@dataclass(frozen=True)
class SourceSettings:
    gdelt_enabled: bool = True
    gdelt_initial_backfill_batches: int = 8
    gdelt_max_batches_per_run: int = 32
    gdelt_base_url: str = GDELT_BASE_URL
    rss_enabled: bool = True
    reddit_enabled: bool = False
    reddit_subreddits: tuple[str, ...] = ()
    reddit_limit_per_subreddit: int = 50
    reddit_pseudonymize_authors: bool = True


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    lake_dir: Path
    checkpoint_dir: Path
    duckdb_path: Path
    dbt_dir: Path
    feeds_file: Path
    environment: str = "local"
    log_level: str = "INFO"
    lake_backend: str = "local"  # local | s3
    sources: SourceSettings = field(default_factory=SourceSettings)
    http: HttpSettings = field(default_factory=HttpSettings)
    aws: AwsSettings = field(default_factory=AwsSettings)


def _load_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _env(name: str, default: str | None = None) -> str | None:
    """Env var if set and non-empty, else `default` (None keeps None)."""
    v = os.environ.get(name)
    return v if v not in (None, "") else default


def _default_data_dir() -> Path:
    """Portable default: ~/.zeitgeist-data (OneDrive-safe on this box via .env)."""
    return Path.home() / "zeitgeist-data"


def _as_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _as_int(value, key: str, errors: list[str]) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        errors.append(f"{key}: expected an int, got {value!r}")
        return 0


def _validate(settings: Settings) -> None:
    errors: list[str] = []
    if settings.environment not in ENVIRONMENTS:
        errors.append(
            f"environment: {settings.environment!r} not in {ENVIRONMENTS}"
        )
    if settings.log_level.upper() not in VALID_LOG_LEVELS:
        errors.append(f"log_level: {settings.log_level!r} not a valid python level")
    if settings.lake_backend not in ("local", "s3"):
        errors.append(f"lake_backend: {settings.lake_backend!r} not in ('local', 's3')")
    if settings.sources.gdelt_initial_backfill_batches < 0:
        errors.append("sources.gdelt.initial_backfill_batches must be >= 0")
    if settings.sources.gdelt_max_batches_per_run < 0:
        errors.append("sources.gdelt.max_batches_per_run must be >= 0 (0 = unlimited)")
    if settings.sources.reddit_limit_per_subreddit < 0:
        errors.append("sources.reddit.limit_per_subreddit must be >= 0")
    if settings.http.timeout <= 0:
        errors.append("http.timeout must be > 0")
    if settings.http.retries < 0:
        errors.append("http.retries must be >= 0")
    if settings.http.backoff_min < 0 or settings.http.backoff_max < settings.http.backoff_min:
        errors.append("http.backoff must satisfy 0 <= backoff_min <= backoff_max")
    if settings.lake_backend == "s3" and not settings.aws.s3_bucket:
        errors.append("lake_backend=s3 requires aws.s3_bucket (or ZEITGEIST_S3_BUCKET)")
    if errors:
        raise ConfigError(errors)


def load_settings(repo_root: Path | None = None) -> Settings:
    """Resolve Settings from (optional) config/settings.yaml + env overrides."""
    root = repo_root or REPO_ROOT
    yaml_path = root / "config" / "settings.yaml"
    raw = _load_yaml(yaml_path) if yaml_path.exists() else {}

    # --- data dir + derived paths -------------------------------------------------
    data_dir = Path(
        _env("ZEITGEIST_DATA_DIR") or raw.get("data_dir") or _default_data_dir()
    ).expanduser()
    lake_dir = Path(_env("ZEITGEIST_LAKE_DIR") or raw.get("lake_dir") or data_dir / "lake")
    duckdb_path = Path(
        _env("ZEITGEIST_DUCKDB_PATH") or raw.get("duckdb_path") or data_dir / "dbt" / "zeitgeist.duckdb"
    )

    # --- environment / logging / backend -----------------------------------------
    environment = (_env("ZEITGEIST_ENVIRONMENT") or raw.get("environment") or "local").lower()
    log_level = (_env("ZEITGEIST_LOG_LEVEL") or raw.get("log_level") or "INFO").upper()
    lake_backend = (_env("ZEITGEIST_LAKE_BACKEND") or raw.get("lake_backend") or "local").lower()

    # --- sources ------------------------------------------------------------------
    src = raw.get("sources", {})
    gdelt = src.get("gdelt", {})
    rss = src.get("rss", {})
    reddit = src.get("reddit", {})
    http = raw.get("http", {})
    aws = raw.get("aws", {})

    errs: list[str] = []
    sources = SourceSettings(
        gdelt_enabled=_as_bool(_env("ZEITGEIST_GDELT_ENABLED", str(gdelt.get("enabled", True)))),
        gdelt_initial_backfill_batches=_as_int(
            _env("ZEITGEIST_GDELT_INITIAL_BACKFILL_BATCHES") or gdelt.get("initial_backfill_batches", 8),
            "gdelt.initial_backfill_batches", errs,
        ),
        gdelt_max_batches_per_run=_as_int(
            _env("ZEITGEIST_GDELT_MAX_BATCHES_PER_RUN") or gdelt.get("max_batches_per_run", 32),
            "gdelt.max_batches_per_run", errs,
        ),
        gdelt_base_url=_env("ZEITGEIST_GDELT_BASE_URL") or gdelt.get("base_url", GDELT_BASE_URL),
        rss_enabled=_as_bool(_env("ZEITGEIST_RSS_ENABLED", str(rss.get("enabled", True)))),
        reddit_enabled=_as_bool(_env("ZEITGEIST_REDDIT_ENABLED", str(reddit.get("enabled", False)))),
        reddit_subreddits=tuple(reddit.get("subreddits", ())),
        reddit_limit_per_subreddit=_as_int(
            reddit.get("limit_per_subreddit", 50), "reddit.limit_per_subreddit", errs,
        ),
        # Pseudonymize handles at ingest (sha256 prefix) per docs/adr/0002;
        # raw handles are never landed unless this is explicitly disabled.
        reddit_pseudonymize_authors=_as_bool(
            _env("ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS", str(reddit.get("pseudonymize_authors", True)))
        ),
    )

    http_settings = HttpSettings(
        timeout=float(_env("ZEITGEIST_HTTP_TIMEOUT") or http.get("timeout", 30.0)),
        retries=_as_int(_env("ZEITGEIST_HTTP_RETRIES") or http.get("retries", 4), "http.retries", errs),
        backoff_min=float(_env("ZEITGEIST_HTTP_BACKOFF_MIN") or http.get("backoff_min", 1.0)),
        backoff_max=float(_env("ZEITGEIST_HTTP_BACKOFF_MAX") or http.get("backoff_max", 20.0)),
        jitter=_as_bool(_env("ZEITGEIST_HTTP_JITTER", str(http.get("jitter", True)))),
    )

    aws_settings = AwsSettings(
        region=_env("AWS_REGION") or _env("AWS_DEFAULT_REGION") or aws.get("region", "us-east-1"),
        s3_bucket=_env("ZEITGEIST_S3_BUCKET") or aws.get("s3_bucket", ""),
        s3_endpoint_url=_env("ZEITGEIST_S3_ENDPOINT_URL") or aws.get("s3_endpoint_url") or None,
        athena_staging=_env("ZEITGEIST_ATHENA_STAGING") or aws.get("athena_staging", "s3://zeitgeist-athena-staging/"),
        athena_database=_env("ZEITGEIST_ATHENA_DATABASE") or aws.get("athena_database", "awsdatacatalog"),
    )

    settings = Settings(
        data_dir=data_dir,
        lake_dir=lake_dir,
        checkpoint_dir=data_dir / "checkpoints",
        duckdb_path=duckdb_path,
        dbt_dir=root / "dbt",
        feeds_file=root / rss.get("feeds_file", "config/rss_feeds.yaml"),
        environment=environment,
        log_level=log_level,
        lake_backend=lake_backend,
        sources=sources,
        http=http_settings,
        aws=aws_settings,
    )
    _validate(settings)
    # carry any int-parse errors surfaced during construction into _validate's error list
    if errs:
        raise ConfigError(errs)
    return settings


def configure_logging(settings: Settings) -> None:
    """Apply the configured log level to the `zeitgeist` logger tree."""
    logging.getLogger("zeitgeist").setLevel(settings.log_level)
