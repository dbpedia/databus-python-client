"""Exercise deployment argument parsing and the CLI publish payload."""

import hashlib
import json
from unittest.mock import Mock

import pytest
from click.testing import CliRunner

from databusclient.api import deploy as deploy_api
from databusclient.cli import app


FILE_URL = "https://data.openflaas.de/milandoj/group-1/artifact-1/version-1/file.txt.bz2"
VERSION_ID = "https://databus.openflaas.de/milandoj/group-1/artifact-1/version-1"
SHA256 = "54407588e5aec9f4ba03778ed979393621a9bd6354aa17ca2b405ad3a172f2de"
FILE_BYTES = b"offline deployment fixture"
FILE_STATS = hashlib.sha256(FILE_BYTES).hexdigest(), len(FILE_BYTES)


@pytest.mark.parametrize(
    ("suffix", "expected"),
    [
        ("|lang=en_type=parsed", {"lang": "en", "type": "parsed"}),
        (f"||txt|bz2|{SHA256}:45", {}),
        ("", {}),
    ],
)
def test_get_content_variants(suffix, expected):
    assert deploy_api._get_content_variants(FILE_URL + suffix) == expected


def test_get_content_variants_rejects_malformed_field():
    with pytest.raises(deploy_api.BadArgumentException, match="Expected 'key=value'"):
        deploy_api._get_content_variants(f"{FILE_URL}|invalidformat")


@pytest.mark.parametrize(
    ("variant_field", "filetype_fields", "expected_variants", "expected_filetype"),
    [
        (
            "type=config_source=databus",
            "|yml|gz",
            {"type": "config", "source": "databus"},
            ("yml", "gz"),
        ),
        ("", "|yml|gz", {}, ("yml", "gz")),
        ("", "|yml", {}, ("yml", "none")),
        ("", "", {}, ("txt", "bz2")),
    ],
)
def test_distribution_cases(
    monkeypatch, variant_field, filetype_fields, expected_variants, expected_filetype
):
    fetch = Mock(side_effect=AssertionError("Unexpected file download"))
    monkeypatch.setattr(deploy_api.requests, "get", fetch)
    distribution = f"{FILE_URL}|{variant_field}{filetype_fields}|{SHA256}:45"

    variants, file_format, compression, checksum, size = deploy_api.get_file_info(
        distribution
    )

    assert variants == expected_variants
    assert (file_format, compression) == expected_filetype
    assert (checksum, size) == (SHA256, 45)
    assert deploy_api.create_distribution(
        FILE_URL, variants, file_format, compression, (checksum, size)
    ) == f"{FILE_URL}|{variant_field}|{file_format}|{compression}|{SHA256}:45"
    fetch.assert_not_called()


@pytest.mark.parametrize("version_option", ["--version-id", "--versionid"])
@pytest.mark.parametrize(
    ("url", "suffix", "expected_stats", "expected_filetype"),
    [
        pytest.param(
            FILE_URL, "", FILE_STATS, ("txt", "bz2"), id="bare-url"
        ),
        pytest.param(
            "https://example.org/dataset.v1.ttl",
            "",
            FILE_STATS,
            ("ttl", "none"),
            id="bare-url-with-dotted-filename",
        ),
        pytest.param(
            "https://example.org/dataset.v1.ttl.gz?token=abc.def",
            "",
            FILE_STATS,
            ("ttl", "gz"),
            id="bare-url-with-compressed-dotted-filename",
        ),
        pytest.param(
            FILE_URL,
            f"||txt|bz2|{SHA256}:45",
            (SHA256, 45),
            ("txt", "bz2"),
            id="explicit-metadata",
        ),
    ],
)
def test_deploy_one_file_without_content_variants(
    monkeypatch, version_option, url, suffix, expected_stats, expected_filetype
):
    fetch = Mock(return_value=Mock(status_code=200, content=FILE_BYTES))
    publish = Mock(return_value=Mock(status_code=200))
    monkeypatch.setattr(deploy_api.requests, "get", fetch)
    monkeypatch.setattr(deploy_api.requests, "post", publish)

    result = CliRunner().invoke(
        app,
        [
            "deploy",
            version_option,
            VERSION_ID,
            "--title",
            "version-1 title",
            "--abstract",
            "version abstract",
            "--description",
            "version description",
            "--license",
            "http://dalicc.net/licenselibrary/AdaptivePublicLicense10",
            "--apikey",
            "test-key",
            url + suffix,
        ],
    )

    assert result.exit_code == 0, result.output
    if suffix:
        fetch.assert_not_called()
    else:
        fetch.assert_called_once_with(url, timeout=30)
    publish.assert_called_once()
    assert publish.call_args.args[0].startswith("https://databus.openflaas.de/api/publish?")
    dataset = json.loads(publish.call_args.kwargs["data"])["@graph"][-1]
    assert dataset["@id"] == VERSION_ID
    expected_checksum, expected_size = expected_stats
    expected_format, expected_compression = expected_filetype
    assert dataset["distribution"] == [
        {
            "@type": "Part",
            "downloadURL": url,
            "formatExtension": expected_format,
            "compression": expected_compression,
            "sha256sum": expected_checksum,
            "byteSize": expected_size,
        }
    ]
