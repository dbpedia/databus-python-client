import requests
from click.testing import CliRunner

from databusclient.cli import app


def test_delete_reports_connection_timeout_without_traceback(monkeypatch):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()

    def timeout(**_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    monkeypatch.setattr("databusclient.cli.api_delete", timeout)

    result = CliRunner().invoke(
        app,
        [
            "delete",
            "--force",
            "--databus-key",
            "k",
            "https://databus.dbpedia.org/u/g/a/1.0",
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_deploy_reports_connection_timeout_without_traceback(monkeypatch):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()

    def timeout(**_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    monkeypatch.setattr("databusclient.api.deploy.create_dataset", timeout)

    result = CliRunner().invoke(
        app,
        [
            "deploy",
            "--version-id",
            "https://databus.dbpedia.org/u/g/a/1.0",
            "--title",
            "t",
            "--abstract",
            "a",
            "--description",
            "d",
            "--license",
            "https://example.org/license",
            "--apikey",
            "k",
            "https://example.org/file.ttl",
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_deploy_metadata_reports_connection_timeout_without_traceback(
    monkeypatch, tmp_path
):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()
    metadata_file = tmp_path / "metadata.json"
    metadata_file.write_text("[]")

    def timeout(*_args, **_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    monkeypatch.setattr("databusclient.api.deploy.deploy_from_metadata", timeout)

    result = CliRunner().invoke(
        app,
        [
            "deploy",
            "--version-id",
            "https://databus.dbpedia.org/u/g/a/1.0",
            "--title",
            "t",
            "--abstract",
            "a",
            "--description",
            "d",
            "--license",
            "https://example.org/license",
            "--apikey",
            "k",
            "--metadata",
            str(metadata_file),
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_deploy_webdav_reports_connection_timeout_without_traceback(
    monkeypatch, tmp_path
):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()
    data_file = tmp_path / "data.ttl"
    data_file.write_text("")

    def timeout(*_args, **_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    def fake_upload(*_args, **_kwargs):
        return []

    monkeypatch.setattr("databusclient.extensions.webdav.upload_to_webdav", fake_upload)

    monkeypatch.setattr("databusclient.api.deploy.deploy_from_metadata", timeout)

    result = CliRunner().invoke(
        app,
        [
            "deploy",
            "--version-id",
            "https://databus.dbpedia.org/u/g/a/1.0",
            "--title",
            "t",
            "--abstract",
            "a",
            "--description",
            "d",
            "--license",
            "https://example.org/license",
            "--apikey",
            "k",
            "--webdav-url",
            "https://cloud.example.org/webdav",
            "--remote",
            "nextcloud",
            "--path",
            "datasets/example",
            str(data_file),
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_manifest_replay_reports_connection_timeout_without_traceback(
    monkeypatch, tmp_path
):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()
    manifest_file = tmp_path / "manifest.jsonld"
    manifest_file.write_text("{}")

    def timeout(*_args, **_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    monkeypatch.setattr("databusclient.cli.replay_manifest", timeout)

    result = CliRunner().invoke(
        app,
        [
            "manifest",
            "replay",
            str(manifest_file),
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_delete_reports_connection_error_without_traceback(monkeypatch):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()

    def connection_error(**_kwargs):
        raise requests.exceptions.ConnectionError(request=request)

    monkeypatch.setattr("databusclient.cli.api_delete", connection_error)

    result = CliRunner().invoke(
        app,
        [
            "delete",
            "--force",
            "--databus-key",
            "k",
            "https://databus.dbpedia.org/u/g/a/1.0",
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org. Check the server address and your network connection."
    ) in result.output
    assert "Traceback" not in result.output


def test_delete_reports_read_timeout_without_traceback(monkeypatch):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()

    def timeout(**_kwargs):
        raise requests.exceptions.ReadTimeout(request=request)

    monkeypatch.setattr("databusclient.cli.api_delete", timeout)

    result = CliRunner().invoke(
        app,
        [
            "delete",
            "--force",
            "--databus-key",
            "k",
            "https://databus.dbpedia.org/u/g/a/1.0",
        ],
    )

    assert result.exit_code == 1
    assert (
        "Error: data.dbpedia.org did not respond in time. The request may still have been processed."
    ) in result.output
    assert "Traceback" not in result.output
