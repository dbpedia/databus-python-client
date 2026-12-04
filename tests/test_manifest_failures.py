"""Regression tests for #131: manifest must reflect failed / not-attempted files."""
import inspect

import requests

from databusclient.api.download import _download_files
from databusclient.manifest.context import ManifestContext
from databusclient.manifest.summary import format_summary
from databusclient.manifest.writer import ManifestWriter

URLS = [f"https://example.org/file{i}.nt.gz" for i in range(1, 4)]


def _run(monkeypatch, behaviour):
    def fake_download_file(url, manifest_context=None, **kwargs):
        outcome = behaviour.get(url, "ok")
        if outcome == "ok":
            manifest_context.record_file(url=url, status="success", size_bytes=10)
        elif outcome == "404":
            manifest_context.record_file(
                url=url, status="failed", error_message="404 Not Found"
            )
        elif outcome == "timeout":
            raise requests.exceptions.Timeout("timed out")

    monkeypatch.setattr("databusclient.api.download._download_file", fake_download_file)
    ctx = ManifestContext(command="download")
    try:
        _download_files(urls=URLS, localDir="/tmp", manifest_context=ctx)
    except requests.exceptions.Timeout:
        pass
    return ManifestWriter.build_manifest_dict(ctx)["dbus:executionResult"]


def test_all_success_is_completed(monkeypatch):
    r = _run(monkeypatch, {})
    assert (r["dbus:totalFiles"], r["dbus:succeeded"]) == (3, 3)
    assert r["dbus:failed"] == 0 and r["dbus:notAttempted"] == 0
    assert r["dbus:status"] == "completed"


def test_first_file_timeout_is_failed(monkeypatch):
    r = _run(monkeypatch, {URLS[0]: "timeout"})
    assert r["dbus:totalFiles"] == 3
    assert r["dbus:succeeded"] == 0
    assert r["dbus:failed"] == 1
    assert r["dbus:notAttempted"] == 2
    assert r["dbus:status"] == "failed"


def test_last_file_timeout_is_partial(monkeypatch):
    r = _run(monkeypatch, {URLS[2]: "timeout"})
    assert r["dbus:totalFiles"] == 3
    assert r["dbus:succeeded"] == 2
    assert r["dbus:failed"] == 1
    assert r["dbus:notAttempted"] == 0
    assert r["dbus:status"] == "partial"


def test_404_mid_run_continues_and_is_partial(monkeypatch):
    r = _run(monkeypatch, {URLS[1]: "404"})
    assert r["dbus:totalFiles"] == 3
    assert r["dbus:succeeded"] == 2
    assert r["dbus:failed"] == 1
    assert r["dbus:notAttempted"] == 0
    assert r["dbus:status"] == "partial"


def test_format_summary_shows_not_attempted():
    manifest = {
        "dbus:executionResult": {
            "dbus:succeeded": 1,
            "dbus:failed": 1,
            "dbus:notAttempted": 2,
        }
    }
    assert "2 not attempted" in format_summary(manifest)


def _engine_with_master():
    from databusclient.workflow import engine as eng

    cls = next(
        c
        for _, c in inspect.getmembers(eng, inspect.isclass)
        if hasattr(c, "_finish_step_manifest")
    )
    inst = object.__new__(cls)
    inst.manifest_context = ManifestContext(command="workflow")
    return inst


def test_engine_does_not_double_count_failed_step():
    engine = _engine_with_master()
    step_ctx = ManifestContext(command="download")
    step_ctx.record_file(url="u1", status="success", size_bytes=1)
    step_ctx.record_file(url="u2", status="failed", error_message="timeout")
    step_ctx.record_file_not_attempted("u3")
    step_ctx.record_file_not_attempted("u4")

    engine._finish_step_manifest(step_ctx, "dl", error=Exception("timeout"))

    r = ManifestWriter.build_manifest_dict(engine.manifest_context)["dbus:executionResult"]
    assert r["dbus:totalFiles"] == 4
    assert r["dbus:failed"] == 1
    assert r["dbus:notAttempted"] == 2


def test_engine_adds_synthetic_entry_when_step_recorded_nothing():
    engine = _engine_with_master()
    step_ctx = ManifestContext(command="download")

    engine._finish_step_manifest(step_ctx, "dl", error=Exception("auth failed"))

    r = ManifestWriter.build_manifest_dict(engine.manifest_context)["dbus:executionResult"]
    assert r["dbus:totalFiles"] == 1
    assert r["dbus:failed"] == 1


def test_format_summary_uses_explicit_status():
    partial_manifest = {
        "dbus:operationError": {"dbus:errorType": "Timeout", "dbus:errorMessage": "Read timed out"},
        "dbus:executionResult": {
            "dbus:succeeded": 2,
            "dbus:failed": 1,
            "dbus:notAttempted": 1,
            "dbus:status": "partial",
        },
    }
    assert "Status   : partial" in format_summary(partial_manifest)

    failed_manifest = {
        "dbus:executionResult": {
            "dbus:succeeded": 0,
            "dbus:failed": 1,
            "dbus:notAttempted": 2,
            "dbus:status": "failed",
        },
    }
    assert "Status   : failed" in format_summary(failed_manifest)


def test_download_group_retains_collected_urls_on_metadata_error(monkeypatch):
    from databusclient.api.download import _download_group

    monkeypatch.setattr(
        "databusclient.api.download.fetch_databus_jsonld",
        lambda uri, **kw: "{}",
    )
    monkeypatch.setattr(
        "databusclient.api.download._get_databus_artifacts_of_group",
        lambda json_str: ["https://example.org/g/a1", "https://example.org/g/a2"],
    )

    def fake_collect(artifact_uri, **kw):
        if artifact_uri.endswith("/a1"):
            return (["https://example.org/f1.ttl", "https://example.org/f2.ttl"], {})
        raise requests.exceptions.Timeout("metadata timeout")

    monkeypatch.setattr("databusclient.api.download._collect_artifact_files", fake_collect)

    ctx = ManifestContext(command="download")
    try:
        _download_group("https://example.org/g", "/tmp", manifest_context=ctx)
    except requests.exceptions.Timeout:
        pass

    r = ManifestWriter.build_manifest_dict(ctx)["dbus:executionResult"]
    assert r["dbus:totalFiles"] == 2
    assert r["dbus:notAttempted"] == 2


def test_top_level_download_records_remaining_file_uris(monkeypatch):
    from databusclient.api.download import download

    def fake_download_file(*args, **kw):
        raise requests.exceptions.Timeout("timed out")

    monkeypatch.setattr("databusclient.api.download._download_file", fake_download_file)

    ctx = ManifestContext(command="download")
    try:
        download(
            localDir="/tmp",
            endpoint="https://example.org",
            databusURIs=[
                "https://example.org/u/g/a/v/file1.ttl",
                "https://example.org/u/g/a/v/file2.ttl",
                "https://example.org/u/g/a/v/file3.ttl",
            ],
            manifest_context=ctx,
        )
    except requests.exceptions.Timeout:
        pass

    r = ManifestWriter.build_manifest_dict(ctx)["dbus:executionResult"]
    assert r["dbus:totalFiles"] == 3
    assert r["dbus:failed"] == 1
    assert r["dbus:notAttempted"] == 2
