"""Tests for reading the optional sha256sum:length field of a distribution."""

import hashlib
from unittest.mock import Mock

import pytest

import databusclient.api.deploy as deploy
from databusclient.api.deploy import _get_file_stats, create_dataset


@pytest.mark.parametrize(
    "distribution",
    [
        "https://example.org/maps/topo.tif|scale=1:50000",
        "https://example.org/file.ttl|time=12:00",
        "https://example.org/file.ttl|ratio=16:9_lang=en",
    ],
)
def test_content_variant_with_colon_is_not_file_stats(distribution):
    """A content variant value with ':' is not the shasum:length tuple."""
    assert _get_file_stats(distribution) == (None, None)


def test_file_stats_are_still_parsed():
    sha = "a" * 64
    assert _get_file_stats(
        f"https://example.org/file.ttl|time=12:00|ttl|gz|{sha}:123"
    ) == (sha, 123)


def test_content_variant_with_colon_uses_the_real_file_stats(monkeypatch):
    """Without a shasum:length tuple the file is downloaded and hashed, also
    when a content variant value contains ':'."""
    content = b"hello world\n"
    monkeypatch.setattr(
        deploy.requests,
        "get",
        Mock(return_value=Mock(status_code=200, content=content)),
    )

    dataset = create_dataset(
        version_id="https://databus.example.org/u/g/a/1",
        artifact_version_title="t",
        artifact_version_abstract="a",
        artifact_version_description="d",
        license_url="https://license.url/test/",
        distributions=["https://example.org/maps/topo.tif|scale=1:50000"],
    )

    part = dataset["@graph"][-1]["distribution"][0]
    assert part["sha256sum"] == hashlib.sha256(content).hexdigest()
    assert part["byteSize"] == len(content)
    assert part["dcv:scale"] == "1:50000"
