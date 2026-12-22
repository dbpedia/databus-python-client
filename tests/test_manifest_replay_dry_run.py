"""--dry-run on manifest replay must never run a download or deploy for real."""

import json

import pytest
from click.testing import CliRunner

from databusclient import cli
from databusclient.manifest.replay import ManifestReplayError, replay_manifest

DOWNLOAD_MANIFEST = {
    "@type": "dbus:OperationManifest",
    "dbus:command": "download",
    "dbus:endpoint": "https://databus.dbpedia.org/sparql",
    "dbus:replayParams": {
        "databusURIs": [
            "https://databus.dbpedia.org/dbpedia/test/artifact/2024.01.01"
        ],
        "all_versions": False,
        "compression": None,
        "convert_format": None,
        "graph_name": None,
        "base_uri": None,
        "graph_mode": "download-url",
        "validate_checksum": False,
        "authurl": None,
        "clientid": None,
    },
}

DEPLOY_MANIFEST = {
    "@type": "dbus:OperationManifest",
    "dbus:command": "deploy",
    "dbus:replayParams": {
        "version_id": "https://databus.dbpedia.org/acct/grp/art/1.0",
        "title": "T",
        "abstract": "A",
        "description": "D",
        "license_url": "https://license.example.org",
        "deploy_mode": "classic",
        "resolved_distributions": [
            {
                "downloadURL": "https://example.org/file.nt",
                "formatExtension": "nt",
                "compression": "none",
                "byteSize": 123,
                "sha256sum": "a" * 64,
            }
        ],
    },
}


@pytest.fixture
def calls(monkeypatch):
    """Record every real download / deploy call."""
    made = []
    monkeypatch.setattr(
        "databusclient.manifest.replay.api_download",
        lambda **kwargs: made.append("download"),
    )
    monkeypatch.setattr(
        "databusclient.manifest.replay.api_create_dataset",
        lambda **kwargs: {"@graph": []},
    )
    monkeypatch.setattr(
        "databusclient.manifest.replay.api_deploy_call",
        lambda **kwargs: made.append("deploy"),
    )
    return made


def _write(tmp_path, manifest):
    path = tmp_path / "run.jsonld"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return str(path)


@pytest.mark.parametrize(
    "manifest", [DOWNLOAD_MANIFEST, DEPLOY_MANIFEST], ids=["download", "deploy"]
)
def test_dry_run_replay_is_refused_and_runs_nothing(tmp_path, calls, manifest):
    path = _write(tmp_path, manifest)

    with pytest.raises(ManifestReplayError, match="only supported for delete"):
        replay_manifest(path, overrides={"dry_run": True, "api_key": "k"})

    assert calls == []


@pytest.mark.parametrize(
    "manifest", [DOWNLOAD_MANIFEST, DEPLOY_MANIFEST], ids=["download", "deploy"]
)
def test_cli_dry_run_replay_fails_and_runs_nothing(tmp_path, calls, manifest):
    path = _write(tmp_path, manifest)

    result = CliRunner().invoke(
        cli.app, ["manifest", "replay", path, "--apikey", "k", "--dry-run"]
    )

    assert result.exit_code != 0
    assert "only supported for delete" in result.output
    assert calls == []


def test_replay_without_dry_run_still_runs(tmp_path, calls):
    path = _write(tmp_path, DEPLOY_MANIFEST)

    result = replay_manifest(path, overrides={"dry_run": False, "api_key": "k"})

    assert result == {"command": "deploy", "executed": True}
    assert calls == ["deploy"]
