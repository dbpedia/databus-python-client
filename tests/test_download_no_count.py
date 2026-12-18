from unittest.mock import Mock

import pytest
from click.testing import CliRunner

import databusclient.api.download as download
from databusclient.cli import app

SOURCE = "https://databus.dbpedia.org/account/group/artifact/2026/file.ttl"
DESTINATION = "https://files.example.org/file.ttl"


def test_no_count_resolves_head_before_get(tmp_path, monkeypatch):
    head = Mock(status_code=302, headers={"Location": DESTINATION})
    get = Mock(side_effect=RuntimeError("stop before writing"))
    monkeypatch.setattr(download.requests, "head", Mock(return_value=head))
    monkeypatch.setattr(download.requests, "get", get)
    with pytest.raises(RuntimeError, match="stop before writing"):
        download._download_file(SOURCE, str(tmp_path), no_count=True)
    download.requests.head.assert_called_once()
    assert download.requests.head.call_args.args == (SOURCE,)
    assert download.requests.head.call_args.kwargs["allow_redirects"] is False
    head.close.assert_called_once()
    assert get.call_args.args == (DESTINATION,)


@pytest.mark.parametrize("status,location", [(405, None), (200, None), (302, SOURCE)])
def test_no_count_never_falls_back_to_counted_get(tmp_path, monkeypatch, status, location):
    head = Mock(status_code=status, headers={"Location": location} if location else {})
    get = Mock()
    monkeypatch.setattr(download.requests, "head", Mock(return_value=head))
    monkeypatch.setattr(download.requests, "get", get)
    with pytest.raises(ValueError, match="without counting"):
        download._download_file(SOURCE, str(tmp_path), no_count=True)
    get.assert_not_called()
    head.close.assert_called_once()


def test_cli_forwards_no_count(monkeypatch):
    api = Mock()
    monkeypatch.setattr("databusclient.cli.api_download", api)
    result = CliRunner().invoke(app, ["download", "--no-count", SOURCE])
    assert result.exit_code == 0, result.output
    assert api.call_args.kwargs["no_count"] is True


@pytest.mark.parametrize("source,alias", [
    (SOURCE, SOURCE.replace(".org/", ".org:443/")),
    ("http://databus.example/file", "http://databus.example:80/file"),
])
def test_no_count_rejects_default_port_alias(source, alias):
    get = Mock()
    with pytest.raises(ValueError, match="source server"):
        download._get_download_response(source, alias, {}, True, get)
    get.assert_not_called()


def test_no_count_checks_every_redirect_before_get():
    first = Mock(status_code=302, headers={"Location": "https://cdn.example.org/file"})
    second = Mock(status_code=307, headers={"Location": SOURCE})
    get = Mock(side_effect=[first, second])
    with pytest.raises(ValueError, match="source server"):
        download._get_download_response(SOURCE, DESTINATION, {}, True, get)
    assert [call.args[0] for call in get.call_args_list] == [DESTINATION, "https://cdn.example.org/file"]
    assert all(call.kwargs["allow_redirects"] is False for call in get.call_args_list)
    first.close.assert_called_once()
    second.close.assert_called_once()


def test_no_count_drops_bearer_on_cross_server_redirect():
    redirect = Mock(status_code=302, headers={"Location": "https://cdn.example.org/file"})
    success = Mock(status_code=200)
    get = Mock(side_effect=[redirect, success])
    assert download._get_download_response(SOURCE, DESTINATION, {"Authorization": "Bearer token"}, True, get) is success
    assert "Authorization" in get.call_args_list[0].kwargs["headers"]
    assert "Authorization" not in get.call_args_list[1].kwargs["headers"]
