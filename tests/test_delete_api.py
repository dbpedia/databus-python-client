"""Offline unit tests for delete API orchestration in databusclient/api/delete.py."""

import json
import types

import pytest
from databusclient.api import delete as delmod


class _DummyManifestContext:
    def __init__(self):
        self.records = []

    def record_file(self, url, status):
        self.records.append((url, status))


def _fake_response(status_code=200, text=""):
    return types.SimpleNamespace(status_code=status_code, text=text)


# ---------------------------------------------------------------------------
# _delete_resource
# ---------------------------------------------------------------------------


def test_delete_resource_skip_returns_without_http(monkeypatch, capsys):
    monkeypatch.setattr(delmod, "_confirm_delete", lambda uri: "skip")
    monkeypatch.setattr(
        delmod.requests,
        "delete",
        lambda *a, **k: pytest.fail("requests.delete should not be called"),
    )

    uri = "https://databus.dbpedia.org/acc/group/art/2024.01.01"
    delmod._delete_resource(uri, databus_key="secret")

    assert f"Skipping: {uri}" in capsys.readouterr().out


def test_delete_resource_cancel_raises_keyboard_interrupt(monkeypatch):
    monkeypatch.setattr(delmod, "_confirm_delete", lambda uri: "cancel")

    with pytest.raises(KeyboardInterrupt, match="Deletion cancelled by user"):
        delmod._delete_resource(
            "https://databus.dbpedia.org/acc/group/art/2024.01.01",
            databus_key="secret",
        )


def test_delete_resource_missing_key_raises_value_error():
    with pytest.raises(ValueError, match="Databus API key must be provided"):
        delmod._delete_resource(
            "https://databus.dbpedia.org/acc/group/art/2024.01.01",
            databus_key=None,
            force=True,
        )


def test_delete_resource_dry_run_records_manifest_without_http(monkeypatch, capsys):
    monkeypatch.setattr(
        delmod,
        "_confirm_delete",
        lambda uri: pytest.fail("dry_run should skip confirmation"),
    )
    monkeypatch.setattr(
        delmod.requests,
        "delete",
        lambda *a, **k: pytest.fail("dry_run should not call requests.delete"),
    )
    manifest = _DummyManifestContext()
    uri = "https://databus.dbpedia.org/acc/group/art/2024.01.01"

    delmod._delete_resource(
        uri, databus_key="secret", dry_run=True, manifest_context=manifest
    )

    assert manifest.records == [(uri, "dry_run")]
    assert f"[DRY RUN] Would delete: {uri}" in capsys.readouterr().out


def test_delete_resource_with_queue_enqueues_without_http(monkeypatch):
    monkeypatch.setattr(
        delmod.requests,
        "delete",
        lambda *a, **k: pytest.fail("queued delete should not call requests.delete"),
    )
    queue = delmod.DeleteQueue("secret")
    uri = "https://databus.dbpedia.org/acc/group/art/2024.01.01"

    delmod._delete_resource(uri, databus_key="secret", force=True, queue=queue)

    assert queue.queue == {uri}


@pytest.mark.parametrize("status_code", [200, 204])
def test_delete_resource_success_sends_headers_and_records_manifest(
    monkeypatch, status_code, capsys
):
    captured = {}

    def fake_delete(url, headers, timeout):
        captured["url"] = url
        captured["headers"] = headers
        captured["timeout"] = timeout
        return _fake_response(status_code=status_code)

    monkeypatch.setattr(delmod, "_confirm_delete", lambda uri: "confirm")
    monkeypatch.setattr(delmod.requests, "delete", fake_delete)
    manifest = _DummyManifestContext()
    uri = "https://databus.dbpedia.org/acc/group/art/2024.01.01"

    delmod._delete_resource(uri, databus_key="my-key", manifest_context=manifest)

    assert captured == {
        "url": uri,
        "headers": {"accept": "*/*", "X-API-KEY": "my-key"},
        "timeout": 30,
    }
    assert manifest.records == [(uri, "success")]
    assert f"Successfully deleted: {uri}" in capsys.readouterr().out


def test_delete_resource_http_error_raises_exception(monkeypatch):
    monkeypatch.setattr(
        delmod.requests,
        "delete",
        lambda *a, **k: _fake_response(status_code=403, text="Forbidden"),
    )
    uri = "https://databus.dbpedia.org/acc/group/art/2024.01.01"

    with pytest.raises(Exception, match=r"403 - Forbidden"):
        delmod._delete_resource(uri, databus_key="bad-key", force=True)


# ---------------------------------------------------------------------------
# _delete_list
# ---------------------------------------------------------------------------


def test_delete_list_forwards_all_arguments(monkeypatch):
    calls = []
    marker_queue = object()
    marker_manifest = object()

    def fake_delete_resource(
        uri, databus_key, dry_run=False, force=False, queue=None, manifest_context=None
    ):
        calls.append((uri, databus_key, dry_run, force, queue, manifest_context))

    monkeypatch.setattr(delmod, "_delete_resource", fake_delete_resource)
    uris = [
        "https://databus.dbpedia.org/acc/g/a/v1",
        "https://databus.dbpedia.org/acc/g/a/v2",
    ]

    delmod._delete_list(
        uris,
        "secret",
        dry_run=True,
        force=True,
        queue=marker_queue,
        manifest_context=marker_manifest,
    )

    assert calls == [
        (uris[0], "secret", True, True, marker_queue, marker_manifest),
        (uris[1], "secret", True, True, marker_queue, marker_manifest),
    ]


# ---------------------------------------------------------------------------
# _delete_artifact
# ---------------------------------------------------------------------------


def test_delete_artifact_single_version_dict(monkeypatch):
    artifact = "https://databus.dbpedia.org/acc/g/a"
    version = f"{artifact}/2024.01.01"
    events = []

    monkeypatch.setattr(
        delmod,
        "fetch_databus_jsonld",
        lambda uri, key: json.dumps({"databus:hasVersion": {"@id": version}}),
    )
    monkeypatch.setattr(
        delmod,
        "_delete_list",
        lambda uris, *a, **k: events.append(("list", uris)),
    )
    monkeypatch.setattr(
        delmod,
        "_delete_resource",
        lambda uri, *a, **k: events.append(("resource", uri)),
    )

    delmod._delete_artifact(artifact, "secret", dry_run=True, force=True)

    assert events == [("list", [version]), ("resource", artifact)]


def test_delete_artifact_multiple_versions_list(monkeypatch):
    artifact = "https://databus.dbpedia.org/acc/g/a"
    v1 = f"{artifact}/2024.01.01"
    v2 = f"{artifact}/2024.02.01"
    events = []

    monkeypatch.setattr(
        delmod,
        "fetch_databus_jsonld",
        lambda uri, key: json.dumps(
            {"databus:hasVersion": [{"@id": v1}, {"other": "ignored"}, {"@id": v2}]}
        ),
    )
    monkeypatch.setattr(
        delmod,
        "_delete_list",
        lambda uris, *a, **k: events.append(("list", uris)),
    )
    monkeypatch.setattr(
        delmod,
        "_delete_resource",
        lambda uri, *a, **k: events.append(("resource", uri)),
    )

    delmod._delete_artifact(artifact, "secret", force=True)

    assert events == [("list", [v1, v2]), ("resource", artifact)]


def test_delete_artifact_no_versions_still_deletes_artifact(monkeypatch, capsys):
    artifact = "https://databus.dbpedia.org/acc/g/a"
    deleted = []

    monkeypatch.setattr(delmod, "fetch_databus_jsonld", lambda uri, key: json.dumps({}))
    monkeypatch.setattr(
        delmod,
        "_delete_list",
        lambda *a, **k: pytest.fail("_delete_list should not be called"),
    )
    monkeypatch.setattr(
        delmod, "_delete_resource", lambda uri, *a, **k: deleted.append(uri)
    )

    delmod._delete_artifact(artifact, "secret", force=True)

    assert deleted == [artifact]
    assert f"No versions found for artifact: {artifact}" in capsys.readouterr().out


def test_delete_artifact_versions_without_ids_still_deletes_artifact(
    monkeypatch, capsys
):
    artifact = "https://databus.dbpedia.org/acc/g/a"
    deleted = []

    monkeypatch.setattr(
        delmod,
        "fetch_databus_jsonld",
        lambda uri, key: json.dumps({"databus:hasVersion": [{"other": "no-id"}]}),
    )
    monkeypatch.setattr(
        delmod,
        "_delete_list",
        lambda *a, **k: pytest.fail("_delete_list should not be called"),
    )
    monkeypatch.setattr(
        delmod, "_delete_resource", lambda uri, *a, **k: deleted.append(uri)
    )

    delmod._delete_artifact(artifact, "secret", force=True)

    assert deleted == [artifact]
    assert (
        f"No version URIs found in artifact JSON-LD for: {artifact}"
        in capsys.readouterr().out
    )


# ---------------------------------------------------------------------------
# delete() orchestration
# ---------------------------------------------------------------------------


def test_delete_routes_all_resource_types_and_executes_deepest_first(
    monkeypatch, capsys
):
    collection = "https://databus.dbpedia.org/acc/collections/my-col"
    file_uri = "https://databus.dbpedia.org/acc/g/a/2024.01.01/data.ttl"
    version = "https://databus.dbpedia.org/acc/g/a/2024.01.01"
    artifact = "https://databus.dbpedia.org/acc/g/a"
    group = "https://databus.dbpedia.org/acc/g"
    unsupported = "https://databus.dbpedia.org/acc"

    artifact_calls = []
    group_calls = []
    http_deleted = []
    manifest = _DummyManifestContext()

    def fake_delete_artifact(
        uri, databus_key, dry_run=False, force=False, queue=None, manifest_context=None
    ):
        artifact_calls.append(uri)
        queue.add_uri(uri)

    def fake_delete_group(
        uri, databus_key, dry_run=False, force=False, queue=None, manifest_context=None
    ):
        group_calls.append(uri)
        queue.add_uri(uri)

    def fake_requests_delete(url, headers, timeout):
        http_deleted.append(url)
        return _fake_response(status_code=204)

    monkeypatch.setattr(delmod, "_delete_artifact", fake_delete_artifact)
    monkeypatch.setattr(delmod, "_delete_group", fake_delete_group)
    monkeypatch.setattr(delmod.requests, "delete", fake_requests_delete)

    delmod.delete(
        [unsupported, file_uri, group, artifact, version, collection],
        databus_key="secret",
        dry_run=False,
        force=True,
        manifest_context=manifest,
    )

    out = capsys.readouterr().out
    assert f"Deleting collection: {collection}" in out
    assert f"Deleting file is not supported via API: {file_uri}" in out
    assert f"Deleting version: {version}" in out
    assert f"Deleting artifact and all its versions: {artifact}" in out
    assert f"Deleting group and all its artifacts and versions: {group}" in out
    assert f"Deleting {unsupported} is not supported." in out
    assert "Executing queued deletions..." in out

    assert artifact_calls == [artifact]
    assert group_calls == [group]
    # Deepest URIs (depth 4) must be deleted before artifacts (depth 3) and groups (depth 2).
    depths = [delmod.DeleteQueue._path_depth(u) for u in http_deleted]
    assert depths == sorted(depths, reverse=True)
    assert set(http_deleted) == {collection, version, artifact, group}
    assert len(manifest.records) == 4
    assert all(status == "success" for _, status in manifest.records)


def test_delete_dry_run_skips_queue_execution(monkeypatch, capsys):
    monkeypatch.setattr(
        delmod.requests,
        "delete",
        lambda *a, **k: pytest.fail("dry_run should never call requests.delete"),
    )
    manifest = _DummyManifestContext()
    version = "https://databus.dbpedia.org/acc/g/a/2024.01.01"

    delmod.delete(
        [version],
        databus_key="secret",
        dry_run=True,
        force=False,
        manifest_context=manifest,
    )

    out = capsys.readouterr().out
    assert f"[DRY RUN] Would delete: {version}" in out
    assert "Executing queued deletions..." not in out
    assert manifest.records == [(version, "dry_run")]
