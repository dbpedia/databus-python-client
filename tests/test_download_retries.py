from datetime import datetime, timedelta, timezone
import email.utils
import hashlib
import json
from types import SimpleNamespace

import pytest
import requests
from click.testing import CliRunner

import databusclient.api.download as dl
from databusclient.api.download import DownloadAuthError
from databusclient.cli import app
from databusclient.manifest.context import ManifestContext
from databusclient.manifest.replay import replay_manifest


class FakeResponse:
    def __init__(self, status_code=200, content=b"hello world", headers=None, chunks=None):
        self.status_code = status_code
        self._content = content
        self._chunks = chunks
        self.closed = False
        self.headers = dict(headers or {})
        if "content-length" not in {k.lower() for k in self.headers} and status_code == 200:
            self.headers["content-length"] = str(len(content))

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(
                f"{self.status_code} Error", response=self
            )

    def iter_content(self, chunk_size=1024):
        if self._chunks is not None:
            for chunk in self._chunks:
                if isinstance(chunk, BaseException):
                    raise chunk
                yield chunk
        else:
            yield self._content

    def close(self):
        self.closed = True


def _stub_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(dl, "time", SimpleNamespace(sleep=lambda s: sleeps.append(s)))
    return sleeps


def test_retry_succeeds_after_connect_timeout_with_exponential_backoff(
    monkeypatch, tmp_path, capsys
):
    sleeps = _stub_sleep(monkeypatch)
    attempts = {"head": 0}

    def fake_head(*args, **kwargs):
        attempts["head"] += 1
        if attempts["head"] <= 3:
            raise requests.exceptions.ConnectTimeout("timed out")
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.head", fake_head)
    monkeypatch.setattr("requests.get", lambda *a, **k: FakeResponse(content=b"ok"))

    dl._download_file(
        "https://zenodo.org/records/1/files/data.ttl",
        localDir=str(tmp_path),
        max_retries=3,
    )

    assert (tmp_path / "data.ttl").read_bytes() == b"ok"
    assert attempts["head"] == 4
    assert sleeps == [1.0, 2.0, 4.0]
    out = capsys.readouterr().out
    assert "attempt 1/3" in out
    assert "attempt 2/3" in out
    assert "attempt 3/3" in out
    assert "Download succeeded" in out
    assert "on retry 3/3" in out


def test_retry_succeeds_after_connection_error(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            raise requests.exceptions.ConnectionError("reset by peer")
        return FakeResponse(content=b"recovered")

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert (tmp_path / "file.ttl").read_bytes() == b"recovered"
    assert calls["get"] == 2
    assert sleeps == [1.0]


@pytest.mark.parametrize("status_code", [408, 429, 500, 502, 503, 504])
def test_retry_succeeds_on_transient_http_status(monkeypatch, tmp_path, capsys, status_code):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            return FakeResponse(status_code=status_code)
        return FakeResponse(content=b"done")

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert (tmp_path / "file.ttl").read_bytes() == b"done"
    assert calls["get"] == 2
    assert sleeps == [1.0]
    assert f"HTTP {status_code}" in capsys.readouterr().out


def test_retry_respects_numeric_and_capped_retry_after_header(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            return FakeResponse(status_code=429, headers={"Retry-After": "5"})
        if calls["get"] == 2:
            return FakeResponse(status_code=429, headers={"Retry-After": "86400"})
        return FakeResponse(content=b"ok")

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=3)

    assert sleeps == [5.0, dl.MAX_RETRY_DELAY]


@pytest.mark.parametrize("bad_value", ["inf", "-inf", "nan", "-5", "garbage", ""])
def test_invalid_retry_after_falls_back_to_backoff(bad_value):
    resp = FakeResponse(status_code=429, headers={"Retry-After": bad_value})
    exc = requests.exceptions.HTTPError("429", response=resp)
    assert dl._compute_retry_delay(2, exc) == 2.0


def test_http_date_retry_after_is_parsed_and_clamped():
    future = datetime.now(timezone.utc) + timedelta(seconds=12)
    header = email.utils.format_datetime(future, usegmt=True)
    resp = FakeResponse(status_code=503, headers={"Retry-After": header})
    exc = requests.exceptions.HTTPError("503", response=resp)
    delay = dl._compute_retry_delay(1, exc)
    assert 0.0 <= delay <= 15.0

    far_future = datetime.now(timezone.utc) + timedelta(hours=2)
    far_header = email.utils.format_datetime(far_future, usegmt=True)
    far_resp = FakeResponse(status_code=503, headers={"Retry-After": far_header})
    far_exc = requests.exceptions.HTTPError("503", response=far_resp)
    assert dl._compute_retry_delay(1, far_exc) == dl.MAX_RETRY_DELAY


def test_exponential_backoff_is_capped_at_max_retry_delay():
    exc = requests.exceptions.ConnectTimeout("timeout")
    assert dl._compute_retry_delay(10, exc) == dl.MAX_RETRY_DELAY


def test_retry_on_truncated_stream_and_chunked_encoding_error_closes_response(
    monkeypatch, tmp_path
):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    responses = []
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            r = FakeResponse(status_code=200, content=b"short", headers={"content-length": "100"})
        elif calls["get"] == 2:
            r = FakeResponse(
                status_code=200,
                headers={"content-length": "10"},
                chunks=[b"abc", requests.exceptions.ChunkedEncodingError("stream broke")],
            )
        else:
            r = FakeResponse(content=b"complete!!")
        responses.append(r)
        return r

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=3)

    assert (tmp_path / "file.ttl").read_bytes() == b"complete!!"
    assert calls["get"] == 3
    assert sleeps == [1.0, 2.0]
    assert all(r.closed for r in responses)


def test_partial_file_is_removed_after_truncation_exhaustion(monkeypatch, tmp_path):
    _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    monkeypatch.setattr(
        "requests.get",
        lambda *a, **k: FakeResponse(
            status_code=200, content=b"partial", headers={"content-length": "100"}
        ),
    )

    with pytest.raises(IOError, match="Content-Length"):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=1)

    assert not (tmp_path / "file.ttl").exists()
    assert not any((tmp_path / dl.PARTIAL_DIR).glob("*/*"))


def test_partial_file_is_removed_after_mid_stream_error_exhaustion(monkeypatch, tmp_path):
    _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    monkeypatch.setattr(
        "requests.get",
        lambda *a, **k: FakeResponse(
            status_code=200,
            headers={"content-length": "10"},
            chunks=[b"abc", requests.exceptions.ChunkedEncodingError("dropped")],
        ),
    )

    with pytest.raises(requests.exceptions.ChunkedEncodingError):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=1)

    assert not (tmp_path / "file.ttl").exists()
    assert not any((tmp_path / dl.PARTIAL_DIR).glob("*/*"))


def test_retry_exhaustion_raises_and_logs_outcome(monkeypatch, tmp_path, capsys):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"head": 0}

    def always_timeout(*args, **kwargs):
        calls["head"] += 1
        raise requests.exceptions.ReadTimeout("still timing out")

    monkeypatch.setattr("requests.head", always_timeout)

    with pytest.raises(requests.exceptions.ReadTimeout):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert calls["head"] == 3
    assert sleeps == [1.0, 2.0]
    out = capsys.readouterr().out
    assert "Download failed" in out
    assert "after 2 retries" in out


def test_retry_exhaustion_on_http_503_logs_status(monkeypatch, tmp_path, capsys):
    sleeps = _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    monkeypatch.setattr("requests.get", lambda *a, **k: FakeResponse(status_code=503))

    with pytest.raises(requests.exceptions.HTTPError):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert sleeps == [1.0, 2.0]
    out = capsys.readouterr().out
    assert "HTTP 503" in out
    assert "after 2 retries" in out


def test_zero_max_retries_disables_retries(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"head": 0}

    def fail_once(*args, **kwargs):
        calls["head"] += 1
        raise requests.exceptions.ConnectTimeout("timeout")

    monkeypatch.setattr("requests.head", fail_once)

    with pytest.raises(requests.exceptions.ConnectTimeout):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=0)

    assert calls["head"] == 1
    assert sleeps == []


@pytest.mark.parametrize("invalid_value", [-1, True, 1.5, "3"])
def test_invalid_max_retries_raises_value_error(tmp_path, invalid_value):
    with pytest.raises(ValueError, match="non-negative integer"):
        dl._download_file(
            "https://example.org/file.ttl",
            localDir=str(tmp_path),
            max_retries=invalid_value,
        )


def test_ssl_error_does_not_retry(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"head": 0}

    def ssl_fail(*args, **kwargs):
        calls["head"] += 1
        raise requests.exceptions.SSLError("certificate verify failed")

    monkeypatch.setattr("requests.head", ssl_fail)

    with pytest.raises(requests.exceptions.SSLError):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=3)

    assert calls["head"] == 1
    assert sleeps == []


def test_forbidden_403_does_not_retry(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def forbidden(*args, **kwargs):
        calls["get"] += 1
        return FakeResponse(status_code=403)

    monkeypatch.setattr("requests.get", forbidden)

    with pytest.raises(DownloadAuthError):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=3)

    assert calls["get"] == 1
    assert sleeps == []


def test_not_found_404_skips_without_retry(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def not_found(*args, **kwargs):
        calls["get"] += 1
        return FakeResponse(status_code=404)

    monkeypatch.setattr("requests.get", not_found)

    dl._download_file("https://example.org/missing.ttl", localDir=str(tmp_path), max_retries=3)

    assert calls["get"] == 1
    assert sleeps == []
    assert not (tmp_path / "missing.ttl").exists()


def test_checksum_mismatch_does_not_retry(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        return FakeResponse(content=b"actual data")

    monkeypatch.setattr("requests.get", fake_get)

    with pytest.raises(IOError, match="Checksum mismatch"):
        dl._download_file(
            "https://example.org/file.ttl",
            localDir=str(tmp_path),
            validate_checksum=True,
            expected_checksum="0" * 64,
            max_retries=3,
        )

    assert calls["get"] == 1
    assert sleeps == []
    assert not (tmp_path / "file.ttl").exists()


def test_checksum_validation_succeeds_after_retry(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    payload = b"valid payload"
    expected = hashlib.sha256(payload).hexdigest()
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            return FakeResponse(status_code=503)
        return FakeResponse(content=payload)

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file(
        "https://example.org/file.ttl",
        localDir=str(tmp_path),
        validate_checksum=True,
        expected_checksum=expected,
        max_retries=2,
    )

    assert calls["get"] == 2
    assert sleeps == [1.0]
    assert (tmp_path / "file.ttl").read_bytes() == payload


def test_manifest_records_single_entry_after_retry(monkeypatch, tmp_path):
    _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        if calls["get"] == 1:
            return FakeResponse(status_code=502)
        return FakeResponse(content=b"data")

    monkeypatch.setattr("requests.get", fake_get)
    ctx = ManifestContext(command="download")

    dl._download_file(
        "https://example.org/file.ttl",
        localDir=str(tmp_path),
        manifest_context=ctx,
        max_retries=2,
    )

    assert len(ctx.files) == 1
    assert ctx.files[0]["status"] == "success"


def test_download_threads_max_retries_to_download_file(monkeypatch, tmp_path):
    captured = {}

    def fake_download_file(url, localDir, **kwargs):
        captured["url"] = url
        captured["max_retries"] = kwargs.get("max_retries")

    monkeypatch.setattr(dl, "_download_file", fake_download_file)

    dl.download(
        localDir=str(tmp_path),
        endpoint="https://databus.dbpedia.org",
        databusURIs=["https://databus.dbpedia.org/user/group/artifact/1.0/data.ttl"],
        max_retries=5,
    )

    assert captured["max_retries"] == 5


def test_cli_max_retries_option_passed_and_recorded_in_manifest(monkeypatch, tmp_path):
    captured = {}

    def fake_download(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr("databusclient.cli.api_download", fake_download)
    manifest_path = tmp_path / "manifest.jsonld"

    result = CliRunner().invoke(
        app,
        [
            "download",
            "https://databus.dbpedia.org/user/group/artifact/1.0/data.ttl",
            "--max-retries",
            "5",
            "--manifest",
            str(manifest_path),
        ],
    )

    assert result.exit_code == 0, result.output
    assert captured["max_retries"] == 5
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["dbus:replayParams"]["max_retries"] == 5


def test_manifest_replay_passes_recorded_and_default_max_retries(monkeypatch, tmp_path):
    captured_calls = []

    def fake_download(**kwargs):
        captured_calls.append(kwargs)

    monkeypatch.setattr("databusclient.manifest.replay.api_download", fake_download)

    new_manifest = tmp_path / "new.jsonld"
    new_manifest.write_text(
        json.dumps(
            {
                "dbus:command": "download",
                "dbus:endpoint": "https://databus.dbpedia.org",
                "dbus:replayParams": {
                    "databusURIs": ["https://databus.dbpedia.org/u/g/a/1.0/f.ttl"],
                    "max_retries": 4,
                },
            }
        ),
        encoding="utf-8",
    )
    old_manifest = tmp_path / "old.jsonld"
    old_manifest.write_text(
        json.dumps(
            {
                "dbus:command": "download",
                "dbus:endpoint": "https://databus.dbpedia.org",
                "dbus:replayParams": {
                    "databusURIs": ["https://databus.dbpedia.org/u/g/a/1.0/f.ttl"],
                },
            }
        ),
        encoding="utf-8",
    )

    replay_manifest(str(new_manifest))
    replay_manifest(str(old_manifest))

    assert captured_calls[0]["max_retries"] == 4
    assert captured_calls[1]["max_retries"] == dl.DEFAULT_MAX_RETRIES


def test_cli_rejects_negative_max_retries():
    result = CliRunner().invoke(
        app,
        [
            "download",
            "https://databus.dbpedia.org/user/group/artifact/1.0/data.ttl",
            "--max-retries",
            "-1",
        ],
    )
    assert result.exit_code != 0


def test_response_closed_on_503_403_and_404_error_paths(monkeypatch, tmp_path):
    _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))

    r_503_first = FakeResponse(status_code=503)
    r_200 = FakeResponse(content=b"ok")
    seq = iter([r_503_first, r_200])
    monkeypatch.setattr("requests.get", lambda *a, **k: next(seq))
    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=1)
    assert r_503_first.closed
    assert r_200.closed

    r_403 = FakeResponse(status_code=403)
    monkeypatch.setattr("requests.get", lambda *a, **k: r_403)
    with pytest.raises(DownloadAuthError):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=1)
    assert r_403.closed

    r_404 = FakeResponse(status_code=404)
    monkeypatch.setattr("requests.get", lambda *a, **k: r_404)
    dl._download_file("https://example.org/missing.ttl", localDir=str(tmp_path), max_retries=1)
    assert r_404.closed


def test_keyboard_interrupt_removes_partial_file(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    calls = {"get": 0}
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    resp = FakeResponse(
        status_code=200,
        headers={"content-length": "10"},
        chunks=[b"abc", KeyboardInterrupt()],
    )

    def fake_get(*args, **kwargs):
        calls["get"] += 1
        return resp

    monkeypatch.setattr("requests.get", fake_get)

    with pytest.raises(KeyboardInterrupt):
        dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert not (tmp_path / "file.ttl").exists()
    assert not any((tmp_path / dl.PARTIAL_DIR).glob("*/*"))
    assert resp.closed
    assert calls["get"] == 1
    assert sleeps == []


def test_head_503_falls_through_to_get_and_succeeds(monkeypatch, tmp_path):
    sleeps = _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=503))
    monkeypatch.setattr("requests.get", lambda *a, **k: FakeResponse(content=b"from get"))

    dl._download_file("https://example.org/file.ttl", localDir=str(tmp_path), max_retries=2)

    assert (tmp_path / "file.ttl").read_bytes() == b"from get"
    assert sleeps == []


def test_user_agent_sent_on_head_and_get_for_every_retry(monkeypatch, tmp_path):
    _stub_sleep(monkeypatch)
    seen_head_ua = []
    seen_get_ua = []

    def fake_head(url, headers=None, **kwargs):
        seen_head_ua.append((headers or {}).get("User-Agent"))
        return FakeResponse(status_code=200)

    def fake_get(url, headers=None, **kwargs):
        seen_get_ua.append((headers or {}).get("User-Agent"))
        if len(seen_get_ua) == 1:
            return FakeResponse(status_code=503)
        return FakeResponse(content=b"ok")

    monkeypatch.setattr("requests.head", fake_head)
    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file(
        "https://example.org/file.ttl",
        localDir=str(tmp_path),
        user_agent="CustomBot/1.0",
        max_retries=2,
    )

    assert seen_head_ua == ["CustomBot/1.0", "CustomBot/1.0"]
    assert seen_get_ua == ["CustomBot/1.0", "CustomBot/1.0"]


def test_workflow_download_step_retry_interaction(monkeypatch, tmp_path):
    from databusclient.workflow.context import StepContext
    from databusclient.workflow.parser import _validate_step
    from databusclient.workflow.steps import DownloadStep

    captured = []
    monkeypatch.setattr(
        "databusclient.workflow.steps.api_download",
        lambda **kwargs: captured.append(kwargs),
    )

    step = DownloadStep()
    base = {
        "name": "dl",
        "command": "download",
        "uri": "https://databus.dbpedia.org/u/g/a/1.0/f.ttl",
        "localDir": str(tmp_path),
    }

    parsed_with_retries = _validate_step({**base, "max_retries": 4}, 0, set())
    assert parsed_with_retries["max_retries"] == 4

    step.run(dict(base), StepContext())
    step.run(
        {**base, "on_error": "retry", "retry": {"max_attempts": 2, "delay_seconds": 1}},
        StepContext(),
    )
    step.run({**base, "on_error": "retry", "max_retries": 4}, StepContext())

    assert "max_retries" not in captured[0]
    assert "max_retries" not in captured[1]
    assert captured[2]["max_retries"] == 4


def test_vault_auth_retry_sends_authorization_and_closes_401_response(
    monkeypatch, tmp_path
):
    sleeps = _stub_sleep(monkeypatch)
    vault_host = next(iter(dl.VAULT_REQUIRED_HOSTS))
    url = f"https://{vault_host}/protected/data.ttl"

    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    monkeypatch.setattr(dl, "__get_vault_access__", lambda *a, **k: "secret-access-token")

    r_401_1 = FakeResponse(status_code=401, headers={"WWW-Authenticate": "Bearer"})
    r_503 = FakeResponse(status_code=503)
    r_401_2 = FakeResponse(status_code=401, headers={"WWW-Authenticate": "Bearer"})
    r_200 = FakeResponse(content=b"protected-data")
    seq = iter([r_401_1, r_503, r_401_2, r_200])
    seen_auth_headers = []

    def fake_get(req_url, headers=None, **kwargs):
        seen_auth_headers.append((headers or {}).get("Authorization"))
        return next(seq)

    monkeypatch.setattr("requests.get", fake_get)

    dl._download_file(
        url,
        localDir=str(tmp_path),
        vault_token_file="dummy-token-file",
        max_retries=2,
    )

    assert (tmp_path / "data.ttl").read_bytes() == b"protected-data"
    assert sleeps == [1.0]
    assert seen_auth_headers == [
        None,
        "Bearer secret-access-token",
        None,
        "Bearer secret-access-token",
    ]
    assert r_401_1.closed
    assert r_503.closed
    assert r_401_2.closed
    assert r_200.closed


def test_open_permission_error_preserves_existing_file(monkeypatch, tmp_path):
    import builtins

    existing = tmp_path / "data.ttl"
    existing.write_bytes(b"original-content")

    _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    monkeypatch.setattr("requests.get", lambda *a, **k: FakeResponse(content=b"new"))

    real_open = builtins.open

    def fail_open(path, mode="r", *args, **kwargs):
        # Data is staged in PARTIAL_DIR first, so that is where opening fails
        if str(path) == str(tmp_path / dl.PARTIAL_DIR / "files" / "data.ttl") and "w" in mode:
            raise PermissionError("read-only file")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", fail_open)

    with pytest.raises(PermissionError):
        dl._download_file("https://example.org/data.ttl", localDir=str(tmp_path), max_retries=1)

    assert existing.exists()
    assert existing.read_bytes() == b"original-content"


def test_retry_ending_in_404_does_not_log_download_succeeded(monkeypatch, tmp_path, capsys):
    _stub_sleep(monkeypatch)
    monkeypatch.setattr("requests.head", lambda *a, **k: FakeResponse(status_code=200))
    seq = iter([FakeResponse(status_code=503), FakeResponse(status_code=404)])
    monkeypatch.setattr("requests.get", lambda *a, **k: next(seq))

    dl._download_file("https://example.org/missing.ttl", localDir=str(tmp_path), max_retries=2)

    out = capsys.readouterr().out
    assert "404" in out
    assert "Download succeeded" not in out
    assert not (tmp_path / "missing.ttl").exists()
