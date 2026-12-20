"""Tests for WebDAV/Nextcloud upload helpers."""

import re
import subprocess

import pytest

from databusclient.extensions import webdav
from databusclient.workflow.steps import DeployStep


@pytest.fixture(autouse=True)
def mock_rclone_on_path(monkeypatch):
    monkeypatch.setattr(webdav.shutil, "which", lambda name: "/usr/bin/rclone")


def test_upload_to_webdav_file_success(tmp_path, monkeypatch):
    sample = tmp_path / "my data.ttl"
    sample.write_bytes(b"hello world")

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append((cmd, kwargs))

    monkeypatch.setattr(webdav.subprocess, "run", fake_run)

    metadata = webdav.upload_to_webdav(
        [str(sample)],
        remote_name="nextcloud",
        remote_path="/datasets/v1",
        webdav_url="https://cloud.example.com/webdav/",
    )

    assert len(calls) == 1
    cmd, kwargs = calls[0]
    assert kwargs.get("check") is True
    assert cmd[:2] == ["rclone", "copyto"]
    assert cmd[3] == "nextcloud:datasets/v1/my data.ttl"
    assert len(metadata) == 1
    assert metadata[0]["filename"] == "my data.ttl"
    assert metadata[0]["size"] == 11
    assert metadata[0]["url"] == "https://cloud.example.com/webdav/datasets/v1/my%20data.ttl"
    assert len(metadata[0]["checksum"]) == 64


def test_upload_to_webdav_directory_success(tmp_path, monkeypatch):
    folder = tmp_path / "release"
    nested = folder / "sub"
    nested.mkdir(parents=True)
    (nested / "a.nt").write_bytes(b"abc")

    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda cmd, **kwargs: calls.append(cmd))

    metadata = webdav.upload_to_webdav(
        [str(folder)],
        remote_name="nextcloud",
        remote_path="uploads",
        webdav_url="https://cloud.example.com/webdav",
    )

    assert calls[0][:2] == ["rclone", "copy"]
    assert calls[0][3] == "nextcloud:uploads/release"
    assert metadata[0]["url"] == "https://cloud.example.com/webdav/uploads/release/sub/a.nt"


def test_upload_to_webdav_empty_source_paths_raises():
    with pytest.raises(ValueError, match=re.escape("source_paths must not be empty")):
        webdav.upload_to_webdav([], "nextcloud", "uploads", "https://cloud.example.com/webdav")


def test_upload_to_webdav_empty_directory_raises(tmp_path, monkeypatch):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    called = False
    monkeypatch.setattr(webdav.subprocess, "run", lambda *a, **kw: setattr(called, "__doc__", None))

    with pytest.raises(ValueError, match=re.escape("Directory contains no files")):
        webdav.upload_to_webdav(
            [str(empty_dir)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert called is False


def test_upload_to_webdav_duplicate_basenames_raises(tmp_path, monkeypatch):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    file_a = dir_a / "data.ttl"
    file_b = dir_b / "data.ttl"
    file_a.write_bytes(b"a")
    file_b.write_bytes(b"b")

    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda cmd, **kwargs: calls.append(cmd))

    with pytest.raises(ValueError, match=re.escape("Duplicate source basename: 'data.ttl'")):
        webdav.upload_to_webdav(
            [str(file_a), str(file_b)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert calls == []


def test_upload_to_webdav_missing_path_fails_before_upload(tmp_path, monkeypatch):
    existing = tmp_path / "ok.ttl"
    existing.write_bytes(b"ok")
    missing = tmp_path / "missing.ttl"

    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda cmd, **kwargs: calls.append(cmd))

    with pytest.raises(FileNotFoundError, match=re.escape("missing.ttl")):
        webdav.upload_to_webdav(
            [str(existing), str(missing)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert calls == []


def test_upload_to_webdav_which_missing_rclone_fails_before_upload(tmp_path, monkeypatch):
    sample = tmp_path / "data.ttl"
    sample.write_bytes(b"data")

    monkeypatch.setattr(webdav.shutil, "which", lambda name: None)
    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda cmd, **kwargs: calls.append(cmd))

    with pytest.raises(RuntimeError, match=re.escape("rclone not found on PATH")):
        webdav.upload_to_webdav(
            [str(sample)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert calls == []


def test_upload_to_webdav_subprocess_rclone_missing_fallback(tmp_path, monkeypatch):
    sample = tmp_path / "data.ttl"
    sample.write_bytes(b"data")

    def fake_run(*args, **kwargs):
        raise FileNotFoundError("No such file or directory: 'rclone'")

    monkeypatch.setattr(webdav.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match=re.escape("rclone not found on PATH")) as exc_info:
        webdav.upload_to_webdav(
            [str(sample)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)


def test_upload_to_webdav_raises_on_rclone_error(tmp_path, monkeypatch):
    first = tmp_path / "first.ttl"
    second = tmp_path / "second.ttl"
    first.write_bytes(b"1")
    second.write_bytes(b"2")

    call_count = 0

    def fake_run(cmd, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise subprocess.CalledProcessError(returncode=1, cmd=cmd)

    monkeypatch.setattr(webdav.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match=re.escape("rclone exited with status 1")) as exc_info:
        webdav.upload_to_webdav(
            [str(first), str(second)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
        )
    assert call_count == 2
    assert isinstance(exc_info.value.__cause__, subprocess.CalledProcessError)


def test_workflow_deploy_step_skips_deploy_when_upload_fails(monkeypatch):
    deploy_called = False

    def fake_upload(*args, **kwargs):
        raise RuntimeError("rclone exited with status 1")

    def fake_deploy(*args, **kwargs):
        nonlocal deploy_called
        deploy_called = True

    monkeypatch.setattr("databusclient.workflow.steps.webdav.upload_to_webdav", fake_upload)
    monkeypatch.setattr("databusclient.workflow.steps.deploy_from_metadata", fake_deploy)

    resolved = {
        "files": ["/tmp/data.ttl"],
        "remote": "nextcloud",
        "path": "uploads",
        "webdav_url": "https://cloud.example.com/webdav",
        "version_id": "https://databus.example.org/u/g/a/v1",
        "title": "T",
        "abstract": "A",
        "description": "D",
        "license": "https://license.example.org",
        "api_key": "secret",
    }

    with pytest.raises(RuntimeError, match=re.escape("rclone exited with status 1")):
        DeployStep()._run_webdav_mode(resolved, "deploy")
    assert deploy_called is False


def test_upload_to_webdav_refreshes_directory_listing_before_upload(tmp_path, monkeypatch):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / "first.ttl").write_bytes(b"1")
    (dir_b / "initial.ttl").write_bytes(b"2")

    calls = 0

    def fake_run(cmd, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            (dir_b / "added_later.ttl").write_bytes(b"3")

    monkeypatch.setattr(webdav.subprocess, "run", fake_run)

    metadata = webdav.upload_to_webdav(
        [str(dir_a), str(dir_b)], "nextcloud", "uploads", "https://cloud.example.com/webdav"
    )
    filenames = {entry["filename"] for entry in metadata}
    assert filenames == {"first.ttl", "initial.ttl", "added_later.ttl"}
