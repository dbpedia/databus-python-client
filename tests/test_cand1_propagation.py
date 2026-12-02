"""CLI and workflow regression coverage for CAND-1 failure propagation."""

import json

import pytest
from click.testing import CliRunner

from databusclient.cli import app
from databusclient.extensions.webdav import WebDAVUploadError
from databusclient.manifest.context import ManifestContext
from databusclient.workflow.context import StepContext
from databusclient.workflow.engine import WorkflowEngine, WorkflowExecutionError


def test_cli_webdav_upload_failure_records_manifest_and_never_deploys(
    monkeypatch, tmp_path
):
    source = tmp_path / "source.ttl"
    source.write_text("data")
    manifest_path = tmp_path / "manifest.json"
    error = WebDAVUploadError(str(source), OSError("rclone failed"))
    deploy_calls = []

    def fail_upload(*args, **kwargs):
        raise error

    monkeypatch.setattr("databusclient.cli.webdav.upload_to_webdav", fail_upload)
    monkeypatch.setattr(
        "databusclient.cli.api_deploy.deploy_from_metadata",
        lambda *args, **kwargs: deploy_calls.append(args),
    )

    result = CliRunner().invoke(
        app,
        [
            "deploy", "--version-id", "https://databus.example/a/g/x/1",
            "--title", "T", "--abstract", "A", "--description", "D",
            "--license", "https://license.example/", "--apikey", "secret",
            "--webdav-url", "https://files.example/", "--remote", "remote",
            "--path", "dataset", "--manifest", str(manifest_path), str(source),
        ],
    )

    assert result.exit_code != 0
    assert "Successfully deployed" not in result.output
    assert deploy_calls == []
    manifest = json.loads(manifest_path.read_text())
    assert "dbus:operationError" in manifest
    assert manifest["dbus:executionResult"]["dbus:failed"] == 0
    assert manifest["dataid:distribution"]["dataid:file"] == []


def test_workflow_webdav_upload_failure_fails_step_without_deploy_or_success_record(
    monkeypatch,
):
    error = WebDAVUploadError("/tmp/source.ttl", OSError("rclone failed"))
    deploy_calls = []
    monkeypatch.setattr(
        "databusclient.workflow.steps.webdav.upload_to_webdav",
        lambda *args, **kwargs: (_ for _ in ()).throw(error),
    )
    monkeypatch.setattr(
        "databusclient.workflow.steps.deploy_from_metadata",
        lambda *args, **kwargs: deploy_calls.append(args),
    )
    manifest = ManifestContext(command="workflow")
    engine = WorkflowEngine(context=StepContext(), manifest_context=manifest)
    step = {
        "name": "publish",
        "command": "deploy",
        "version_id": "https://databus.example/a/g/x/1",
        "title": "T",
        "abstract": "A",
        "description": "D",
        "license": "https://license.example/",
        "api_key": "key",
        "webdav_url": "https://files.example/",
        "remote": "remote",
        "path": "dataset",
        "files": ["/tmp/source.ttl"],
    }

    with pytest.raises(WorkflowExecutionError, match="Step 'publish' failed"):
        engine.run([step])

    assert engine.results[0].status == "failed"
    assert deploy_calls == []
    assert [entry["status"] for entry in manifest.files] == ["failed"]
    assert all(entry["status"] != "success" for entry in manifest.files)
