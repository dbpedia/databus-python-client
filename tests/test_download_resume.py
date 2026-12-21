import hashlib
import json
from types import SimpleNamespace

import pytest
import requests

import databusclient.api.download as dl

URL = "https://example.org/data.ttl"


class FakeResponse:
    def __init__(self, status_code=200, chunks=(b"helloworld",), headers=None, url=""):
        self.status_code = status_code
        self.url = url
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

    monkeypatch.setattr("requests.get", fake_get)
    monkeypatch.setattr(dl, "time", SimpleNamespace(sleep=lambda s: None))
    return sent


STAGING = dl.PARTIAL_DIR


def _leave_partial(tmp_path, data=b"hello", url=URL, validator='"abc"', final_url=None):
    (tmp_path / STAGING / "files").mkdir(parents=True, exist_ok=True)
    (tmp_path / STAGING / "meta").mkdir(parents=True, exist_ok=True)
    (tmp_path / STAGING / "files" / "data.ttl").write_bytes(data)
    meta = {"url": url, "validator": validator}
    if final_url is not None:
        meta["final_url"] = final_url
    (tmp_path / STAGING / "meta" / "data.ttl.json").write_text(json.dumps(meta))


def _no_partial_files(tmp_path):
    return not any((tmp_path / STAGING).glob("*/*"))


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

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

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

    assert (tmp_path / STAGING / "files" / "data.ttl").read_bytes() == b"hello"
    assert json.loads((tmp_path / STAGING / "meta" / "data.ttl.json").read_text()) == {
        "url": URL,
        "final_url": URL,
        "validator": '"abc"',
    }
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


def test_range_with_unknown_total_restarts_without_a_range(monkeypatch, tmp_path):
    # "bytes 5-7/*" does not show that byte 7 is the last one, so the file could be short.
    _leave_partial(tmp_path)
    unknown_total = FakeResponse(206, (b"wor",), {"content-length": "3", "Content-Range": "bytes 5-7/*"})
    sent = _serve(monkeypatch, unknown_total, _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [("bytes=5-", '"abc"'), (None, None)]
    assert _no_partial_files(tmp_path)


def test_range_that_stops_before_the_end_restarts_without_a_range(monkeypatch, tmp_path):
    _leave_partial(tmp_path)
    short = FakeResponse(206, (b"wor",), {"content-length": "3", "Content-Range": "bytes 5-7/10"})
    sent = _serve(monkeypatch, short, _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [("bytes=5-", '"abc"'), (None, None)]


def test_partial_response_to_a_full_request_is_rejected(monkeypatch, tmp_path):
    # Without Range, a 206 carries only part of the file; it must not be saved as the file.
    unsolicited = _partial(5, b"world")
    _serve(monkeypatch, unsolicited)

    with pytest.raises(IOError, match="partial response"):
        dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert not (tmp_path / "data.ttl").exists()
    assert _no_partial_files(tmp_path)


def test_resume_from_a_different_final_url_restarts(monkeypatch, tmp_path):
    # The same strong ETag on another mirror does not prove the bytes are the same file.
    _leave_partial(tmp_path, final_url="https://mirror-a.example.org/data.ttl")
    from_b = FakeResponse(
        206,
        (b"world",),
        {"content-length": "5", "Content-Range": "bytes 5-9/10"},
        url="https://mirror-b.example.org/data.ttl",
    )
    sent = _serve(monkeypatch, from_b, _full(b"HELLOWORLD"))

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"HELLOWORLD"
    assert sent == [("bytes=5-", '"abc"'), (None, None)]


def test_checksum_mismatch_keeps_an_existing_destination_file(monkeypatch, tmp_path):
    (tmp_path / "data.ttl").write_bytes(b"previous version")
    _serve(monkeypatch, _full(b"corrupted!"))
    expected = hashlib.sha256(b"helloworld").hexdigest()

    with pytest.raises(IOError, match="Checksum mismatch"):
        dl._download_file(
            URL, localDir=str(tmp_path), max_retries=0, validate_checksum=True, expected_checksum=expected
        )

    assert (tmp_path / "data.ttl").read_bytes() == b"previous version"
    assert _no_partial_files(tmp_path)


def test_dataset_file_named_like_a_staging_file_is_not_touched(monkeypatch, tmp_path):
    # A dataset may contain both data.ttl and data.ttl.part; downloading one must not delete the other.
    (tmp_path / "data.ttl.part").write_bytes(b"a real dataset file")
    _serve(monkeypatch, _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert (tmp_path / "data.ttl.part").read_bytes() == b"a real dataset file"


def test_workflow_outputs_exclude_unfinished_downloads(tmp_path):
    from databusclient.workflow.steps import DownloadStep

    _leave_partial(tmp_path)
    (tmp_path / "done.ttl").write_bytes(b"x")

    assert DownloadStep._collect_output_files(str(tmp_path)) == [str(tmp_path / "done.ttl")]


def test_workflow_outputs_keep_graphs_converted_into_a_folder_named_like_staging(tmp_path):
    from databusclient.workflow.steps import DownloadStep

    _leave_partial(tmp_path)
    # The graphs of a converted ".databus-partial.nq" go to ".databus-partial/".
    graph = tmp_path / STAGING / "graph1.ttl"
    graph.write_bytes(b"x")

    assert DownloadStep._collect_output_files(str(tmp_path)) == [str(graph)]


def test_sibling_cleanup_keeps_staging_for_an_in_progress_download(monkeypatch, tmp_path):
    _serve(monkeypatch, _full(ETag='"abc"'))
    _, metadata_path = dl._partial_paths(str(tmp_path / "data.ttl"))
    sibling_paths = dl._partial_paths(str(tmp_path / "sibling.ttl"))

    def open_after_sibling_cleanup(path, *args, **kwargs):
        if path == metadata_path:
            dl._remove_partial(*sibling_paths)
        return open(path, *args, **kwargs)

    monkeypatch.setattr(dl, "open", open_after_sibling_cleanup, raising=False)

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert _no_partial_files(tmp_path)


def test_staged_payload_named_like_metadata_survives_a_sibling_download(monkeypatch, tmp_path):
    # An interrupted download of data.ttl.json must not be wiped by a later download of data.ttl.
    (tmp_path / STAGING / "files").mkdir(parents=True)
    (tmp_path / STAGING / "meta").mkdir(parents=True)
    (tmp_path / STAGING / "files" / "data.ttl.json").write_bytes(b"partial json")
    (tmp_path / STAGING / "meta" / "data.ttl.json.json").write_text(
        json.dumps({"url": "https://example.org/data.ttl.json", "validator": '"j"'})
    )
    _serve(monkeypatch, _full())

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert (tmp_path / STAGING / "files" / "data.ttl.json").read_bytes() == b"partial json"


def test_resume_and_restart_answer_a_vault_challenge(monkeypatch, tmp_path):
    # The range goes out again with the token; the restart starts at the original URL, so it is challenged too.
    vault_url = f"https://{next(iter(dl.VAULT_REQUIRED_HOSTS))}/data.ttl"
    _leave_partial(tmp_path)
    monkeypatch.setattr(dl, "__get_vault_access__", lambda *a, **k: "token")
    replies = [
        FakeResponse(401, (), {"WWW-Authenticate": "Bearer"}, url=vault_url),
        FakeResponse(416, (), url=vault_url),
        FakeResponse(401, (), {"WWW-Authenticate": "Bearer"}, url=vault_url),
        FakeResponse(200, (b"helloworld",), {"content-length": "10"}, url=vault_url),
    ]
    queue = list(replies)
    sent = []

    def fake_get(url, headers=None, **kwargs):
        sent.append((url, headers.get("Range"), headers.get("Authorization")))
        return queue.pop(0)

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file(URL, localDir=str(tmp_path), max_retries=0, vault_token_file="token-file")

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [
        (URL, "bytes=5-", None),
        (vault_url, "bytes=5-", "Bearer token"),
        (URL, None, None),
        (vault_url, None, "Bearer token"),
    ]
    assert all(reply.closed for reply in replies)


def test_redirected_download_is_resumed_through_the_original_url(monkeypatch, tmp_path):
    # Databus redirects every request, so the partial file must be found again by the URL that was asked for.
    mirror = "https://mirror.example.org/data.ttl"
    first = _interrupted(ETag='"abc"')
    second = _partial(5, b"world")
    first.url = second.url = mirror
    sent = _serve(monkeypatch, first, second)

    dl._download_file(URL, localDir=str(tmp_path), max_retries=1)

    assert (tmp_path / "data.ttl").read_bytes() == b"helloworld"
    assert sent == [(None, None), ("bytes=5-", '"abc"')]
