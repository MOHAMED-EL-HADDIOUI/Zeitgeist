"""CLI wiring: pipeline orchestration and stage short-circuit."""

from __future__ import annotations

from types import SimpleNamespace

from zeitgeist import cli


def test_pipeline_stops_on_first_failing_stage(tmp_path, monkeypatch):
    calls = []

    def fake_ingest(args):
        calls.append("ingest")
        return 3  # non-zero -> pipeline must abort here

    def fake_dbt(args):
        calls.append("dbt")
        return 0

    def fake_quality(args):
        calls.append("quality")
        return 0

    monkeypatch.setattr(cli, "cmd_ingest", fake_ingest)
    monkeypatch.setattr(cli, "cmd_dbt", fake_dbt)
    monkeypatch.setattr(cli, "cmd_quality", fake_quality)
    # avoid running load_settings against a real/absent config in this unit test
    monkeypatch.setattr(
        cli, "load_settings",
        lambda repo_root: SimpleNamespace(repo_root=repo_root, environment="test"),
    )
    args = SimpleNamespace(repo_root=None)

    assert cli.cmd_pipeline(args) == 3
    assert calls == ["ingest"]  # dbt and quality never ran


def test_pipeline_runs_all_stages_on_success(tmp_path, monkeypatch):
    calls = []

    def fake_ok(args):
        calls.append(args)
        return 0

    monkeypatch.setattr(cli, "cmd_ingest", lambda a: calls.append("ingest") or 0)
    monkeypatch.setattr(cli, "cmd_dbt", lambda a: calls.append("dbt") or 0)
    monkeypatch.setattr(cli, "cmd_quality", lambda a: calls.append("quality") or 0)
    monkeypatch.setattr(
        cli, "load_settings",
        lambda repo_root: SimpleNamespace(repo_root=repo_root, environment="test"),
    )
    args = SimpleNamespace(repo_root=None)

    assert cli.cmd_pipeline(args) == 0
    assert calls == ["ingest", "dbt", "quality"]
