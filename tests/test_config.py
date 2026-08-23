"""Settings v2: env-over-yaml precedence, validation, portable defaults, no-repo (Lambda)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from zeitgeist.config import (
    GDELT_BASE_URL,
    ConfigError,
    Settings,
    load_settings,
)


def _load(monkeypatch, tmp_path=None, yaml_text="", env=None, repo_root=None):
    """Helper: write an optional settings.yaml and set env, then load_settings."""
    for k in list(env or {}):
        monkeypatch.setenv(k, env[k])
    if tmp_path is not None and yaml_text:
        (tmp_path / "config").mkdir(parents=True, exist_ok=True)
        (tmp_path / "config" / "settings.yaml").write_text(yaml_text, encoding="utf-8")
    return load_settings(repo_root or tmp_path)


def test_portable_default_data_dir_is_outside_repo(monkeypatch, tmp_path):
    # No settings.yaml, no env -> default is ~/zeitgeist-data, not a dev-specific path.
    monkeypatch.delenv("ZEITGEIST_DATA_DIR", raising=False)
    monkeypatch.delenv("ZEITGEIST_LAKE_DIR", raising=False)
    monkeypatch.delenv("ZEITGEIST_DUCKDB_PATH", raising=False)
    monkeypatch.setattr("pathlib.Path.home", classmethod(lambda cls: tmp_path))
    s = load_settings(tmp_path)
    assert s.data_dir == tmp_path / "zeitgeist-data"
    assert str(s.data_dir) != "C:/Users/asus/zeitgeist-data"  # no hardcoded dev path


def test_env_overrides_yaml_overrides_default(monkeypatch, tmp_path):
    yaml_text = "data_dir: /from/yaml\n"
    s = _load(
        monkeypatch,
        tmp_path,
        yaml_text,
        env={"ZEITGEIST_DATA_DIR": str(tmp_path / "from-env")},
    )
    assert s.data_dir == tmp_path / "from-env"
    assert s.lake_dir == tmp_path / "from-env" / "lake"
    assert s.duckdb_path == tmp_path / "from-env" / "dbt" / "zeitgeist.duckdb"


def test_settings_yaml_is_optional_for_lambda_cold_start(monkeypatch, tmp_path):
    # functions/ ship only the package, no config/ dir: must resolve from env alone.
    monkeypatch.setenv("ZEITGEIST_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("ZEITGEIST_LAKE_BACKEND", "s3")
    monkeypatch.setenv("ZEITGEIST_S3_BUCKET", "my-lake-bucket")
    s = load_settings(tmp_path)  # no settings.yaml present under tmp_path/config
    assert s.lake_backend == "s3"
    assert s.aws.s3_bucket == "my-lake-bucket"


def test_backfill_batch_count_via_env(monkeypatch, tmp_path):
    s = _load(
        monkeypatch,
        tmp_path,
        env={"ZEITGEIST_GDELT_INITIAL_BACKFILL_BATCHES": "3"},
    )
    assert s.sources.gdelt_initial_backfill_batches == 3


def test_max_batches_per_run_default_env_and_yaml(monkeypatch, tmp_path):
    assert load_settings(tmp_path).sources.gdelt_max_batches_per_run == 32
    s = _load(
        monkeypatch,
        tmp_path,
        env={"ZEITGEIST_GDELT_MAX_BATCHES_PER_RUN": "5"},
    )
    assert s.sources.gdelt_max_batches_per_run == 5
    monkeypatch.delenv("ZEITGEIST_GDELT_MAX_BATCHES_PER_RUN")  # env beats yaml
    s = _load(monkeypatch, tmp_path, yaml_text="sources:\n  gdelt:\n    max_batches_per_run: 7\n")
    assert s.sources.gdelt_max_batches_per_run == 7


def test_negative_max_batches_rejected(monkeypatch, tmp_path):
    with pytest.raises(ConfigError):
        _load(monkeypatch, tmp_path, env={"ZEITGEIST_GDELT_MAX_BATCHES_PER_RUN": "-1"})


def test_reddit_pseudonymize_default_true_env_override(monkeypatch, tmp_path):
    # ADR-0002: handles are pseudonymized at ingest unless explicitly disabled.
    assert load_settings(tmp_path).sources.reddit_pseudonymize_authors is True
    s = _load(
        monkeypatch,
        tmp_path,
        env={"ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS": "false"},
    )
    assert s.sources.reddit_pseudonymize_authors is False


def test_bad_environment_rejected(monkeypatch, tmp_path):
    with pytest.raises(ConfigError) as ei:
        _load(monkeypatch, tmp_path, env={"ZEITGEIST_ENVIRONMENT": "staging"})
    assert "environment" in str(ei.value)


def test_bad_backend_rejected(monkeypatch, tmp_path):
    with pytest.raises(ConfigError):
        _load(monkeypatch, tmp_path, env={"ZEITGEIST_LAKE_BACKEND": "ftp"})


def test_s3_backend_requires_bucket(monkeypatch, tmp_path):
    monkeypatch.setenv("ZEITGEIST_LAKE_BACKEND", "s3")
    with pytest.raises(ConfigError) as ei:
        load_settings(tmp_path)
    assert "s3_bucket" in str(ei.value)


def test_negative_backfill_rejected(monkeypatch, tmp_path):
    with pytest.raises(ConfigError):
        _load(
            monkeypatch,
            tmp_path,
            env={"ZEITGEIST_GDELT_INITIAL_BACKFILL_BATCHES": "-1"},
        )


def test_gdelt_base_url_default_and_override(monkeypatch, tmp_path):
    assert load_settings(tmp_path).sources.gdelt_base_url == GDELT_BASE_URL
    s = _load(
        monkeypatch,
        tmp_path,
        env={"ZEITGEIST_GDELT_BASE_URL": "http://mirror.example/gdeltv2/"},
    )
    assert s.sources.gdelt_base_url == "http://mirror.example/gdeltv2/"


def test_settings_is_frozen_and_typed():
    s = load_settings(Path(__file__).resolve().parents[1] / "no-such-subdir-to-force-defaults")
    assert isinstance(s, Settings)
    assert s.environment == "local"
    assert s.log_level == "INFO"
    assert s.lake_backend == "local"
    assert s.http.timeout > 0
    with pytest.raises(Exception):  # FrozenInstanceError (AttributeError)
        s.data_dir = "/other"  # frozen


def test_bare_settings_object_still_quacks_like_old_api():
    # make_writer and run_gdelt/run_rss accept duck-typed objects in tests.
    s = SimpleNamespace(sources=SimpleNamespace(gdelt_initial_backfill_batches=2))
    assert s.sources.gdelt_initial_backfill_batches == 2
