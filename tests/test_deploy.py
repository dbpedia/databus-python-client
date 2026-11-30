"""Client tests"""

from collections import OrderedDict

import pytest

from databusclient.api.deploy import (
    create_dataset,
    create_distribution,
    get_file_info,
    _get_content_variants,
    BadArgumentException,
)

EXAMPLE_URL = "https://raw.githubusercontent.com/dbpedia/databus/608482875276ef5df00f2360a2f81005e62b58bd/server/app/api/swagger.yml"


def test_get_content_variants():
    # With content variants
    cvs = _get_content_variants(
        "https://example.com/file.ttl|lang=en_type=parsed|ttl|none|sha256hash|12345"
    )
    assert cvs == {
        "lang": "en",
        "type": "parsed",
    }

    # Without content variants
    cvs = _get_content_variants(
        "https://example.com/file.ttl||ttl|none|sha256hash|12345"
    )
    assert cvs == {}

    csv = _get_content_variants("https://example.com/file.ttl")
    assert csv == {}

    # Wrong format
    with pytest.raises(BadArgumentException):
        _ = _get_content_variants("https://example.com/file.ttl|invalidformat")


EXAMPLE_SHA256 = "088e6161bf8b4861bdd4e9f517be4441b35a15346cb9d2d3c6d2e3d6cd412030"
EXAMPLE_SIZE = 59986


def test_distribution_cases(monkeypatch):
    monkeypatch.setattr(
        "databusclient.api.deploy._load_file_stats",
        lambda _url: (EXAMPLE_SHA256, EXAMPLE_SIZE),
    )

    metadata_args_with_filler = OrderedDict()
    metadata_args_with_filler["type=config_source=databus"] = ""
    metadata_args_with_filler["yml"] = None
    metadata_args_with_filler["none"] = None
    metadata_args_with_filler[f"{EXAMPLE_SHA256}:{EXAMPLE_SIZE}"] = None

    # test by leaving out an argument each
    uri = EXAMPLE_URL
    parameters = list(metadata_args_with_filler.keys())
    full_dst_string = f"{uri}|{'|'.join(parameters)}"

    for i in range(len(parameters)):
        if i == 1:
            continue

        dst_string = f"{uri}"
        for j in range(len(parameters)):
            if j == i:
                replacement = metadata_args_with_filler[parameters[j]]
                if replacement is not None:
                    dst_string += f"|{replacement}"
            else:
                dst_string += f"|{parameters[j]}"

        (
            cvs,
            format_extension,
            compression,
            sha256sum,
            content_length,
        ) = get_file_info(dst_string)

        created_dst_str = create_distribution(
            uri, cvs, format_extension, compression, (sha256sum, content_length)
        )

        # Omitting compression (i == 2) or stats (i == 3) resolves to defaults
        expected_dst_str = dst_string if i == 0 else full_dst_string
        assert created_dst_str == expected_dst_str


def test_empty_cvs(monkeypatch):
    monkeypatch.setattr(
        "databusclient.api.deploy._load_file_stats",
        lambda _url: (EXAMPLE_SHA256, EXAMPLE_SIZE),
    )

    dst = [create_distribution(url=EXAMPLE_URL, cvs={})]

    dataset = create_dataset(
        version_id="https://dev.databus.dbpedia.org/user/group/artifact/1970.01.01/",
        artifact_version_title="Test Title",
        artifact_version_abstract="Test abstract blabla",
        artifact_version_description="Test description blabla",
        license_url="https://license.url/test/",
        distributions=dst,
    )

    correct_dataset = {
        "@context": "https://downloads.dbpedia.org/databus/context.jsonld",
        "@graph": [
            {
                "@id": "https://dev.databus.dbpedia.org/user/group/artifact",
                "@type": "Artifact",
                "title": "Test Title",
                "abstract": "Test abstract blabla",
                "description": "Test description blabla",
            },
            {
                "@type": ["Version", "Dataset"],
                "@id": "https://dev.databus.dbpedia.org/user/group/artifact/1970.01.01",
                "hasVersion": "1970.01.01",
                "title": "Test Title",
                "abstract": "Test abstract blabla",
                "description": "Test description blabla",
                "license": "https://license.url/test/",
                "distribution": [
                    {
                        "@type": "Part",
                        "formatExtension": "yml",
                        "compression": "none",
                        "downloadURL": EXAMPLE_URL,
                        "byteSize": EXAMPLE_SIZE,
                        "sha256sum": EXAMPLE_SHA256,
                    }
                ],
            },
        ],
    }

    assert dataset == correct_dataset
