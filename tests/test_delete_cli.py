"""CLI tests for the delete command's error handling."""

from click.testing import CliRunner

from databusclient.cli import app


def test_cli_reports_failed_delete_without_traceback(monkeypatch):
    uri = "https://databus.dbpedia.org/example/group/artifact/v1.0"

    def failed_delete(**_kwargs):
        raise Exception(f"Failed to delete {uri}: 404 - Not Found")

    monkeypatch.setattr("databusclient.cli.api_delete", failed_delete)

    result = CliRunner().invoke(
        app, ["delete", uri, "--databus-key", "dummy", "--force"]
    )

    assert result.exit_code == 1
    assert f"Error: Failed to delete {uri}: 404 - Not Found" in result.output
    assert "Traceback" not in result.output


def test_cli_delete_cancel_aborts_cleanly(monkeypatch):
    def cancelled_delete(**_kwargs):
        raise KeyboardInterrupt("Deletion cancelled by user.")

    monkeypatch.setattr("databusclient.cli.api_delete", cancelled_delete)

    result = CliRunner().invoke(
        app,
        [
            "delete",
            "https://databus.dbpedia.org/example/group/artifact/v1.0",
            "--databus-key",
            "dummy",
        ],
    )

    assert result.exit_code == 1
    assert "Aborted!" in result.output
    assert "Traceback" not in result.output


def test_cli_delete_eof_at_prompt_aborts_cleanly(monkeypatch):
    def eof_delete(**_kwargs):
        raise EOFError

    monkeypatch.setattr("databusclient.cli.api_delete", eof_delete)

    result = CliRunner().invoke(
        app,
        [
            "delete",
            "https://databus.dbpedia.org/example/group/artifact/v1.0",
            "--databus-key",
            "dummy",
        ],
    )

    assert result.exit_code == 1
    assert "Aborted!" in result.output
    assert "Traceback" not in result.output
