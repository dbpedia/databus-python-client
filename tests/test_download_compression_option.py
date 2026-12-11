"""Tests for the compression value check at the start of download() (#129)."""

import gzip
import os

import pytest

from databusclient.api import download as dl

FILE_URL = "https://databus.example.org/acc/g/a/2024.01.01/data.ttl"
BODY = b"<a> <b> <c> .\n"


class FakeResponse:
    status_code = 200

    def __init__(self, body=b""):
        self.headers = {"content-length": str(len(body))}
        self._body = body

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self._body


@pytest.fixture
def fake_http(monkeypatch):
    calls = []

    def fake_head(url, *args, **kwargs):
        calls.append(("HEAD", url))
        return FakeResponse()

    def fake_get(url, *args, **kwargs):
        calls.append(("GET", url))
        return FakeResponse(BODY)

    monkeypatch.setattr(dl.requests, "head", fake_head)
    monkeypatch.setattr(dl.requests, "get", fake_get)
    return calls


def _files(root):
    return sorted(f for _, _, names in os.walk(root) for f in names)


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, None),
        ("", None),
        ("gz", "gz"),
        ("GZ", "gz"),
        ("Bz2", "bz2"),
        ("xz", "xz"),
        ("NONE", "none"),
    ],
)
def test_normalize_compression(value, expected):
    assert dl._normalize_compression(value) == expected


@pytest.mark.parametrize("value", ["zip", "gzip", "tar.gz"])
def test_normalize_compression_rejects_unknown(value):
    with pytest.raises(ValueError, match="Unsupported compression"):
        dl._normalize_compression(value)


def test_unknown_compression_fails_before_any_request(fake_http, tmp_path):
    with pytest.raises(ValueError, match="Unsupported compression: zip"):
        dl.download(str(tmp_path), None, [FILE_URL], compression="zip")

    assert fake_http == []
    assert _files(tmp_path) == []


def test_uppercase_compression_works_like_lowercase(fake_http, tmp_path):
    dl.download(str(tmp_path), None, [FILE_URL], compression="GZ")

    assert _files(tmp_path) == ["data.ttl.gz"]
    gz_path = next(
        os.path.join(root, f) for root, _, names in os.walk(tmp_path) for f in names
    )
    with gzip.open(gz_path, "rb") as f:
        assert f.read() == BODY
