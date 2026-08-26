"""CLI wiring: pipeline orchestration and stage short-circuit."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from zeitgeist import cli


def test_pipeline_stops_on_first_failing_stage(tmp_path, monkeypatch):
    calls = []

    def fake_ingest(args):
        calls.append("ingest")
        return 3  # non-zero -> pipeline must abort here

    monkeypatch.setattr(cli, "cmd_ingest", fake_ingest)

    def make_stage(name):
        def _stage(args):
            calls.append(name)
            return 0

        return _stage

    for stage in ("cmd_freshness", "cmd_dbt", "cmd_quality"):
        monkeypatch.setattr(cli, stage, make_stage(stage))
    # avoid running load_settings against a real/absent config in this unit test
    monkeypatch.setattr(
        cli, "load_settings",
        lambda repo_root: SimpleNamespace(repo_root=repo_root, environment="test"),
    )
    args = SimpleNamespace(repo_root=None)

    assert cli.cmd_pipeline(args) == 3
    assert calls == ["ingest"]  # freshness/dbt/quality never ran


def test_pipeline_runs_all_stages_on_success(tmp_path, monkeypatch):
    calls: list[str] = []

    def fake_ok(name):
        def _stage(args):
            calls.append(name)
            return 0

        return _stage

    monkeypatch.setattr(cli, "cmd_ingest", fake_ok("ingest"))
    monkeypatch.setattr(cli, "cmd_freshness", fake_ok("freshness"))
    monkeypatch.setattr(cli, "cmd_dbt", fake_ok("dbt"))
    monkeypatch.setattr(cli, "cmd_quality", fake_ok("quality"))
    monkeypatch.setattr(
        cli, "load_settings",
        lambda repo_root: SimpleNamespace(repo_root=repo_root, environment="test"),
    )
    args = SimpleNamespace(repo_root=None)

    assert cli.cmd_pipeline(args) == 0
    assert calls == ["ingest", "freshness", "dbt", "quality"]


def test_run_dbt_injects_resolved_paths_into_subprocess_env(monkeypatch):
    """Regression: dbt/profiles.yml and dbt/models/sources.yml resolve their
    paths via env_var() fallbacks that must never be silently reached when the
    zeitgeist CLI runs - otherwise dbt can disagree with `settings` (and the
    duckdb writer lock) about which files it is touching. `_run_dbt` must pass
    the settings-resolved paths explicitly, every time."""
    captured = {}

    def fake_call(cmd, env=None):
        captured["env"] = env
        return 0

    monkeypatch.setattr(cli.subprocess, "call", fake_call)
    settings = SimpleNamespace(
        dbt_dir=Path("/repo/dbt"),
        duckdb_path=Path("/data/dbt/zeitgeist.duckdb"),
        lake_dir=Path("/data/lake"),
    )

    assert cli._run_dbt(settings, ["build"]) == 0
    assert captured["env"]["ZEITGEIST_DUCKDB_PATH"] == str(settings.duckdb_path)
    assert captured["env"]["ZEITGEIST_LAKE_DIR"] == str(settings.lake_dir)
