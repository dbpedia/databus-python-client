"""Offline CLI coverage for missing and forbidden download files."""

import json
from unittest.mock import Mock

import pytest
import requests
from click.testing import CliRunner

import databusclient.api.download as download
from databusclient.cli import app


FILE_URL = "https://example.org/account/group/artifact/2026/unavailable.nt"
NEXT_URL = "https://example.org/account/group/artifact/2026/available.nt"


@pytest.mark.parametrize(
    ("status_code", "exit_code", "message"),
    [
        (404, 0, "was not found (404)"),
        (403, 1, "Error: Access forbidden"),
    ],
)
def test_download_cli_reports_http_failures(
    monkeypatch, tmp_path, status_code, exit_code, message
):
    head = requests.Response()
    head.status_code = 200
    failure = requests.Response()
    failure.status_code = status_code
    failure.url = FILE_URL
    success = Mock(status_code=200, headers={"Content-Length": "4"})
    success.iter_content.return_value = iter([b"data"])
    fetch = Mock(side_effect={FILE_URL: failure, NEXT_URL: success}.__getitem__)

    monkeypatch.setattr(download.requests, "head", lambda *args, **kwargs: head)
    monkeypatch.setattr(download.requests, "get", lambda url, **kwargs: fetch(url))

    destination = tmp_path / "downloads"
    manifest = tmp_path / "download.jsonld"
    result = CliRunner().invoke(
        app,
        [
            "download",
            FILE_URL,
            NEXT_URL,
            "--localdir",
            str(destination),
            "--manifest",
            str(manifest),
        ],
    )

    assert result.exit_code == exit_code, result.output
    assert message in result.output
    assert not list(destination.rglob("unavailable.nt"))
    data = json.loads(manifest.read_text(encoding="utf-8"))
    if status_code == 404:
        assert [call.args[0] for call in fetch.call_args_list] == [FILE_URL, NEXT_URL]
        assert next(destination.rglob("available.nt")).read_bytes() == b"data"
        summary = data["dbus:executionResult"]
        assert summary["dbus:failed"] == summary["dbus:succeeded"] == 1
    else:
        fetch.assert_called_once_with(FILE_URL)
        assert not list(destination.rglob("available.nt"))
        assert "Access forbidden" in data["dbus:operationError"]["dbus:errorMessage"]
