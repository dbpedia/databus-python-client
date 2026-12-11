"""Regression tests for refusing deployments without file metadata."""

import pytest

from databusclient.api import deploy as deploy_api


@pytest.mark.parametrize("metadata", [None, []])
def test_deploy_from_metadata_rejects_empty_metadata_before_publish(
    monkeypatch, metadata
):
    calls = []
    monkeypatch.setattr(deploy_api, "deploy", lambda *args: calls.append(args))

    with pytest.raises(deploy_api.DeployError, match="no distribution metadata"):
        deploy_api.deploy_from_metadata(
            metadata,
            "https://databus.example/account/group/artifact/1",
            "title",
            "abstract",
            "description",
            "https://license.example/",
            "api-key",
        )

    assert calls == []


def test_empty_metadata_converter_remains_empty():
    assert deploy_api.create_distributions_from_metadata([]) == []
