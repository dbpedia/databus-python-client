"""Tests for manifest and workflow CLI commands."""

import pytest
from click.testing import CliRunner
from databusclient import cli
from databusclient.api.download import DownloadAuthError
from databusclient.manifest.replay import ManifestReplayError
from databusclient.workflow import steps as steps_module
from databusclient.workflow.parser import WorkflowParseError


def _create_dummy_file(tmp_path, name="input.jsonld", content="{}"):
    path = tmp_path / name
    path.write_text(content, encoding="utf-8")
    return path


class _OkStep:
    def run(self, step_config, context):
        pass


class _FailingStep:
    def run(self, step_config, context):
        raise RuntimeError("step boom")


# ---------------------------------------------------------------------------
# manifest replay
# ---------------------------------------------------------------------------


def test_manifest_replay_minimal_overrides_and_output(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    captured = {}

    def fake_replay(path, overrides):
        captured["path"] = path
        captured["overrides"] = overrides
        return {"command": "download"}

    monkeypatch.setattr(cli, "replay_manifest", fake_replay)

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(manifest_file)])

    assert result.exit_code == 0
    assert captured["path"] == str(manifest_file)
    assert captured["overrides"] == {"force": False, "dry_run": False}
    assert "Replayed command: download" in result.output
    assert f"Source manifest: {manifest_file}" in result.output


def test_manifest_replay_maps_all_overrides(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    captured = {}

    def fake_replay(path, overrides):
        captured["overrides"] = overrides
        return {"command": "deploy"}

    monkeypatch.setattr(cli, "replay_manifest", fake_replay)

    result = CliRunner().invoke(
        cli.app,
        [
            "manifest",
            "replay",
            str(manifest_file),
            "--localdir",
            "/tmp/out",
            "--databus",
            "https://example.org/sparql",
            "--vault-token",
            "/tmp/token",
            "--databus-key",
            "dk-secret",
            "--apikey",
            "api-secret",
            "--force",
            "--dry-run",
        ],
    )

    assert result.exit_code == 0
    assert captured["overrides"] == {
        "localDir": "/tmp/out",
        "endpoint": "https://example.org/sparql",
        "token": "/tmp/token",
        "databus_key": "dk-secret",
        "api_key": "api-secret",
        "force": True,
        "dry_run": True,
    }
    assert "Replayed command: deploy" in result.output


def test_manifest_replay_delete_dry_run_message(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    monkeypatch.setattr(
        cli,
        "replay_manifest",
        lambda path, overrides: {
            "command": "delete",
            "executed": False,
            "dry_run": True,
        },
    )

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(manifest_file)])

    assert result.exit_code == 0
    assert "Delete replay: dry run only, nothing was deleted." in result.output
    assert f"Source manifest: {manifest_file}" in result.output
    assert "Replayed command:" not in result.output


def test_manifest_replay_delete_cancelled_message(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    monkeypatch.setattr(
        cli,
        "replay_manifest",
        lambda path, overrides: {
            "command": "delete",
            "executed": False,
            "dry_run": False,
        },
    )

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(manifest_file)])

    assert result.exit_code == 0
    assert "Delete replay cancelled" in result.output
    assert f"Source manifest: {manifest_file}" in result.output
    assert "Replayed command:" not in result.output


def test_manifest_replay_delete_executed_message(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    monkeypatch.setattr(
        cli,
        "replay_manifest",
        lambda path, overrides: {"command": "delete", "executed": True},
    )

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(manifest_file)])

    assert result.exit_code == 0
    assert "Replayed command: delete" in result.output
    assert f"Source manifest: {manifest_file}" in result.output


@pytest.mark.parametrize(
    "exc, message",
    [
        (ManifestReplayError("bad manifest"), "bad manifest"),
        (DownloadAuthError("missing token"), "missing token"),
        (ValueError("invalid option"), "invalid option"),
        (RuntimeError("unexpected boom"), "unexpected boom"),
    ],
)
def test_manifest_replay_errors_exit_nonzero(tmp_path, monkeypatch, exc, message):
    manifest_file = _create_dummy_file(tmp_path)

    def raise_error(path, overrides):
        raise exc

    monkeypatch.setattr(cli, "replay_manifest", raise_error)

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(manifest_file)])

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    assert f"Error: {message}" in result.output


def test_manifest_replay_missing_file_fails(tmp_path):
    missing = tmp_path / "does-not-exist.jsonld"

    result = CliRunner().invoke(cli.app, ["manifest", "replay", str(missing)])

    assert result.exit_code != 0
    assert "does not exist" in result.output


# ---------------------------------------------------------------------------
# manifest summary
# ---------------------------------------------------------------------------


def test_manifest_summary_success(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)
    loaded_manifest = {"dbus:command": "download"}
    captured = {}

    def fake_load(path):
        captured["path"] = path
        return loaded_manifest

    def fake_format(manifest):
        captured["manifest"] = manifest
        return "Command  : download\nStatus   : completed"

    monkeypatch.setattr(cli, "load_manifest", fake_load)
    monkeypatch.setattr(cli, "format_summary", fake_format)

    result = CliRunner().invoke(cli.app, ["manifest", "summary", str(manifest_file)])

    assert result.exit_code == 0
    assert captured["path"] == str(manifest_file)
    assert captured["manifest"] is loaded_manifest
    assert "Command  : download" in result.output
    assert "Status   : completed" in result.output


def test_manifest_summary_error(tmp_path, monkeypatch):
    manifest_file = _create_dummy_file(tmp_path)

    def raise_error(path):
        raise ManifestReplayError("corrupt manifest")

    monkeypatch.setattr(cli, "load_manifest", raise_error)

    result = CliRunner().invoke(cli.app, ["manifest", "summary", str(manifest_file)])

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    assert "Error: corrupt manifest" in result.output


def test_manifest_summary_missing_file_fails(tmp_path):
    missing = tmp_path / "does-not-exist.jsonld"

    result = CliRunner().invoke(cli.app, ["manifest", "summary", str(missing)])

    assert result.exit_code != 0
    assert "does not exist" in result.output


# ---------------------------------------------------------------------------
# workflow run
# ---------------------------------------------------------------------------


def test_workflow_run_success_without_manifest(tmp_path, monkeypatch):
    workflow_file = _create_dummy_file(
        tmp_path, name="workflow.yaml", content="steps: []"
    )
    write_calls = []

    monkeypatch.setattr(
        cli,
        "parse_workflow",
        lambda path: {"steps": [{"name": "dl", "command": "download"}]},
    )
    monkeypatch.setitem(steps_module.STEP_REGISTRY, "download", _OkStep)
    monkeypatch.setattr(
        cli.ManifestWriter,
        "write",
        staticmethod(lambda ctx, path: write_calls.append(path)),
    )

    result = CliRunner().invoke(cli.app, ["workflow", "run", str(workflow_file)])

    assert result.exit_code == 0
    assert "Workflow complete." in result.output
    assert "  dl: success" in result.output
    assert "Command  : workflow" in result.output
    assert write_calls == []


def test_workflow_run_manifest_flag_overrides_yaml(tmp_path, monkeypatch):
    workflow_file = _create_dummy_file(
        tmp_path, name="workflow.yaml", content="steps: []"
    )
    yaml_manifest = tmp_path / "from-yaml.jsonld"
    cli_manifest = tmp_path / "from-cli.jsonld"

    monkeypatch.setattr(
        cli,
        "parse_workflow",
        lambda path: {
            "manifest": str(yaml_manifest),
            "steps": [{"name": "dl", "command": "download"}],
        },
    )
    monkeypatch.setitem(steps_module.STEP_REGISTRY, "download", _OkStep)

    result = CliRunner().invoke(
        cli.app,
        ["workflow", "run", str(workflow_file), "--manifest", str(cli_manifest)],
    )

    assert result.exit_code == 0
    assert cli_manifest.exists()
    assert not yaml_manifest.exists()
    assert f"Manifest written to {cli_manifest}" in result.output


def test_workflow_run_manifest_falls_back_to_yaml_key(tmp_path, monkeypatch):
    workflow_file = _create_dummy_file(
        tmp_path, name="workflow.yaml", content="steps: []"
    )
    yaml_manifest = tmp_path / "from-yaml.jsonld"

    monkeypatch.setattr(
        cli,
        "parse_workflow",
        lambda path: {
            "manifest": str(yaml_manifest),
            "steps": [{"name": "dl", "command": "download"}],
        },
    )
    monkeypatch.setitem(steps_module.STEP_REGISTRY, "download", _OkStep)

    result = CliRunner().invoke(cli.app, ["workflow", "run", str(workflow_file)])

    assert result.exit_code == 0
    assert yaml_manifest.exists()
    assert f"Manifest written to {yaml_manifest}" in result.output


def test_workflow_run_parse_error_exits_before_running(tmp_path, monkeypatch):
    workflow_file = _create_dummy_file(tmp_path, name="workflow.yaml", content="bad: [")

    def raise_parse_error(path):
        raise WorkflowParseError("invalid yaml")

    def fail_if_called(*args, **kwargs):
        raise AssertionError("WorkflowEngine should not be constructed on parse error")

    monkeypatch.setattr(cli, "parse_workflow", raise_parse_error)
    monkeypatch.setattr(cli, "WorkflowEngine", fail_if_called)

    result = CliRunner().invoke(cli.app, ["workflow", "run", str(workflow_file)])

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    assert "Error: invalid yaml" in result.output


def test_workflow_run_execution_error_reports_and_writes_manifest(
    tmp_path, monkeypatch
):
    workflow_file = _create_dummy_file(
        tmp_path, name="workflow.yaml", content="steps: []"
    )
    manifest_out = tmp_path / "failed-run.jsonld"

    monkeypatch.setattr(
        cli,
        "parse_workflow",
        lambda path: {"steps": [{"name": "dl", "command": "download"}]},
    )
    monkeypatch.setitem(steps_module.STEP_REGISTRY, "download", _FailingStep)

    result = CliRunner().invoke(
        cli.app,
        ["workflow", "run", str(workflow_file), "--manifest", str(manifest_out)],
    )

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    assert "Workflow failed." in result.output
    assert "  dl: failed" in result.output
    assert f"Manifest written to {manifest_out}" in result.output
    assert manifest_out.exists()
    assert "Error: Step 'dl' failed: step boom" in result.output


def test_workflow_run_unwritable_manifest_warns_without_failing(tmp_path, monkeypatch):
    workflow_file = _create_dummy_file(
        tmp_path, name="workflow.yaml", content="steps: []"
    )
    manifest_out = tmp_path / "unwritable.jsonld"

    monkeypatch.setattr(
        cli,
        "parse_workflow",
        lambda path: {"steps": [{"name": "dl", "command": "download"}]},
    )
    monkeypatch.setitem(steps_module.STEP_REGISTRY, "download", _OkStep)

    def raise_os_error(ctx, path):
        raise OSError("disk full")

    monkeypatch.setattr(cli.ManifestWriter, "write", staticmethod(raise_os_error))

    result = CliRunner().invoke(
        cli.app,
        ["workflow", "run", str(workflow_file), "--manifest", str(manifest_out)],
    )

    assert result.exit_code == 0
    assert "Workflow complete." in result.output
    assert (
        f"WARNING: Manifest could not be written to {manifest_out}: disk full"
        in result.output
    )


def test_workflow_run_missing_file_fails(tmp_path):
    missing = tmp_path / "does-not-exist.yaml"

    result = CliRunner().invoke(cli.app, ["workflow", "run", str(missing)])

    assert result.exit_code != 0
    assert "does not exist" in result.output
