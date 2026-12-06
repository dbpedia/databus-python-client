import hashlib
import json
from types import SimpleNamespace

import pytest
import requests

import databusclient.api.download as dl

URL = "https://example.org/data.ttl"


class FakeResponse:
    def __init__(self, status_code=200, chunks=(b"helloworld",), headers=None):
        self.status_code = status_code
        self._chunks = chunks
        self.headers = dict(headers or {})
        self.closed = False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(f"{self.status_code} Error", response=self)

    def iter_content(self, chunk_size=1024):
        for chunk in self._chunks:
            if isinstance(chunk, BaseException):
                raise chunk
            yield chunk

    def close(self):
        self.closed = True


def _full(body=b"helloworld", **headers):
    return FakeResponse(200, (body,), {"content-length": str(len(body)), **headers})


def _interrupted(first=b"hello", total=10, **headers):
    error = requests.exceptions.ChunkedEncodingError("IncompleteRead")
    return FakeResponse(200, (first, error), {"content-length": str(total), **headers})


def _partial(start, body, total=10):
    end = start + len(body) - 1
    return FakeResponse(
        206,
        (body,),
        {"content-length": str(len(body)), "Content-Range": f"bytes {start}-{end}/{total}"},
    )


def _serve(monkeypatch, *responses):
    """Answer GETs with `responses` in order and record the Range/If-Range headers sent."""
    queue = list(responses)
    sent = []

    def fake_get(url, headers=None, **kwargs):
        headers = headers or {}
        sent.append((headers.get("Range"), headers.get("If-Range")))
        return queue.pop(0)

    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(200))
    monkeypatch.setattr("requests.get", fake_get)
    monkeypatch.setattr(dl, "time", SimpleNamespace(sleep=lambda s: None))
    return sent


def _leave_partial(tmp_path, data=b"hello", url=URL, validator='"abc"'):
    (tmp_path / "data.ttl.part").write_bytes(data)
    (tmp_path / "data.ttl.part.json").write_text(json.dumps({"url": url, "validator": validator}))


def _no_partial_files(tmp_path):
    return not (tmp_path / "data.ttl.part").exists() and not (tmp_path / "data.ttl.part.json").exists()


def test_retry_resumes_an_interrupted_download_with_a_range_request(monkeypatch, tmp_path):
    sent = _serve(monkeypatch, _interrupted(ETag='"abc"'), _partial(5, b"world"))

    dl._download_file(URL, localDir=str(tmp_path), max_retries=1)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [(None, None), ("bytes=5-", '"abc"')]
    assert _no_partial_files(tmp_path)


def test_partial_file_from_an_earlier_run_is_resumed(monkeypatch, tmp_path):
    _leave_partial(tmp_path)
    sent = _serve(monkeypatch, _partial(5, b"world"))

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [("bytes=5-", '"abc"')]
    assert _no_partial_files(tmp_path)


def test_full_response_to_a_range_request_restarts_the_file(monkeypatch, tmp_path):
    # If-Range: the server sends the whole file when it changed since the partial was written.
    _leave_partial(tmp_path)
    _serve(monkeypatch, _full(b"HELLOWORLD", ETag='"new"'))

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"HELLOWORLD"
    assert _no_partial_files(tmp_path)


def test_range_not_satisfiable_restarts_without_a_range(monkeypatch, tmp_path):
    _leave_partial(tmp_path)
    sent = _serve(monkeypatch, FakeResponse(416, ()), _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [("bytes=5-", '"abc"'), (None, None)]


def test_unexpected_content_range_drops_the_partial_file(monkeypatch, tmp_path):
    _leave_partial(tmp_path)
    sent = _serve(monkeypatch, _partial(3, b"loworld"), _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=1)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [("bytes=5-", '"abc"'), (None, None)]


def test_partial_file_for_another_url_is_not_resumed(monkeypatch, tmp_path):
    _leave_partial(tmp_path, url="https://example.org/other/data.ttl")
    sent = _serve(monkeypatch, _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert sent == [(None, None)]
    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"


def test_without_a_validator_the_partial_file_is_not_kept(monkeypatch, tmp_path):
    # Without ETag or Last-Modified a change on the server could not be detected.
    sent = _serve(monkeypatch, _interrupted(), _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=1)

    assert sent == [(None, None), (None, None)]
    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"


def test_weak_etag_is_skipped_in_favour_of_last_modified(monkeypatch, tmp_path):
    last_modified = "Wed, 02 Dec 2026 10:00:00 GMT"
    sent = _serve(
        monkeypatch,
        _interrupted(ETag='W/"weak"', **{"Last-Modified": last_modified}),
        _partial(5, b"world"),
    )

    dl._download_file(URL, localDir=str(tmp_path), max_retries=1)

    assert sent[1] == ("bytes=5-", last_modified)


def test_interruption_with_retries_exhausted_keeps_the_partial_file(monkeypatch, tmp_path):
    _serve(monkeypatch, _interrupted(ETag='"abc"'))

    with pytest.raises(requests.exceptions.ChunkedEncodingError):
        dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl.part").read_bytes() == b"hello"
    assert json.loads((tmp_path / "data.ttl.part.json").read_text()) == {"url": URL, "validator": '"abc"'}
    assert not (tmp_path / "data.ttl").exists()


def test_checksum_is_validated_on_the_resumed_file(monkeypatch, tmp_path):
    _leave_partial(tmp_path)
    _serve(monkeypatch, _partial(5, b"world"))
    expected = hashlib.sha256(b"helloworld").hexdigest()

    dl._download_file(
        URL, localDir=str(tmp_path), max_retries=0, validate_checksum=True, expected_checksum=expected
    )

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"


def test_checksum_mismatch_after_resume_removes_the_file(monkeypatch, tmp_path):
    _leave_partial(tmp_path, data=b"HELLO")
    _serve(monkeypatch, _partial(5, b"world"))
    expected = hashlib.sha256(b"helloworld").hexdigest()

    with pytest.raises(IOError, match="Checksum mismatch"):
        dl._download_file(
            URL, localDir=str(tmp_path), max_retries=0, validate_checksum=True, expected_checksum=expected
        )

    assert not (tmp_path / "data.ttl").exists()
    assert _no_partial_files(tmp_path)
