"""Regression tests for fail-fast WebDAV uploads."""

import subprocess

import pytest

from databusclient.extensions import webdav


@pytest.fixture(autouse=True)
def rclone_is_available(monkeypatch):
    monkeypatch.setattr(webdav.shutil, "which", lambda _name: "/usr/bin/rclone")


def test_upload_success_returns_metadata_after_rclone_succeeds(tmp_path, monkeypatch):
    source = tmp_path / "data.ttl"
    source.write_bytes(b"payload")
    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda command, check: calls.append(command))

    metadata = webdav.upload_to_webdav(
        [str(source)], "remote:", "dataset", "https://files.example/"
    )

    assert len(calls) == 1
    assert calls[0][3] == "remote:dataset/data.ttl"
    assert metadata == [
        {
            "filename": "data.ttl",
            "checksum": "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5",
            "size": 7,
            "url": "https://files.example/dataset/data.ttl",
        }
    ]


def test_missing_rclone_fails_before_hashing_any_source_or_subprocess(
    tmp_path, monkeypatch
):
    sources = [tmp_path / "first.ttl", tmp_path / "second.ttl"]
    for source in sources:
        source.write_bytes(b"payload")
    monkeypatch.setattr(webdav.shutil, "which", lambda _name: None)
    checksum_calls = []
    subprocess_calls = []
    monkeypatch.setattr(
        webdav,
        "compute_sha256_and_length",
        lambda path: checksum_calls.append(path),
    )
    monkeypatch.setattr(
        webdav.subprocess, "run", lambda *args, **kwargs: subprocess_calls.append(args)
    )

    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(source) for source in sources],
            "remote",
            "dataset",
            "https://files.example/",
        )

    assert caught.value.path == str(sources[0])
    assert isinstance(caught.value.cause, FileNotFoundError)
    assert caught.value.__cause__ is caught.value.cause
    assert checksum_calls == []
    assert subprocess_calls == []


@pytest.mark.parametrize(
    "failure",
    [
        FileNotFoundError("rclone missing"),
        subprocess.CalledProcessError(1, ["rclone", "copyto"]),
    ],
)
def test_upload_rclone_failures_raise_with_path_and_cause(
    tmp_path, monkeypatch, failure
):
    source = tmp_path / "data.ttl"
    source.write_bytes(b"payload")

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr(webdav.subprocess, "run", fail)
    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(source)], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == str(source)
    assert caught.value.cause is failure
    assert caught.value.__cause__ is failure


def test_upload_subprocess_oserror_is_wrapped_with_path_and_cause(
    tmp_path, monkeypatch
):
    source = tmp_path / "data.ttl"
    source.write_bytes(b"payload")
    cause = PermissionError("operation not permitted")

    def fail(*args, **kwargs):
        raise cause

    monkeypatch.setattr(webdav.subprocess, "run", fail)
    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(source)], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == str(source)
    assert caught.value.cause is cause
    assert caught.value.__cause__ is cause


def test_missing_source_raises_before_rclone(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda *a, **k: calls.append(a))
    missing = str(tmp_path / "missing.ttl")

    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [missing], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == missing
    assert isinstance(caught.value.cause, FileNotFoundError)
    assert calls == []


def test_empty_directory_raises_before_rclone(tmp_path, monkeypatch):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    calls = []
    monkeypatch.setattr(webdav.subprocess, "run", lambda *a, **k: calls.append(a))

    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(empty_dir)], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == str(empty_dir)
    assert isinstance(caught.value.cause, ValueError)
    assert calls == []


def test_partial_upload_failure_raises_and_does_not_return_metadata(
    tmp_path, monkeypatch
):
    first = tmp_path / "first.ttl"
    second = tmp_path / "second.ttl"
    first.write_bytes(b"first")
    second.write_bytes(b"second")
    calls = 0

    def fail_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise subprocess.CalledProcessError(1, args[0])

    monkeypatch.setattr(webdav.subprocess, "run", fail_second)
    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(first), str(second)], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == str(second)
    assert calls == 2


def test_checksum_oserror_is_wrapped_with_source_path(tmp_path, monkeypatch):
    source = tmp_path / "data.ttl"
    source.write_bytes(b"payload")
    cause = PermissionError("permission denied")

    def fail_checksum(_path):
        raise cause

    monkeypatch.setattr(webdav, "compute_sha256_and_length", fail_checksum)
    with pytest.raises(webdav.WebDAVUploadError) as caught:
        webdav.upload_to_webdav(
            [str(source)], "remote", "dataset", "https://files.example/"
        )

    assert caught.value.path == str(source)
    assert caught.value.cause is cause
    assert caught.value.__cause__ is cause
