"""Client tests for deploy helpers."""

import pytest

from databusclient.api.deploy import (
    BadArgumentException,
    _get_content_variants,
    create_dataset,
    create_distribution,
    get_file_info,
)

EXAMPLE_URL = "https://raw.githubusercontent.com/dbpedia/databus/608482875276ef5df00f2360a2f81005e62b58bd/server/app/api/swagger.yml"


def test_get_content_variants():
    cvs = _get_content_variants(
        "https://example.com/file.ttl|lang=en_type=parsed|ttl|none|sha256hash|12345"
    )
    assert cvs == {"lang": "en", "type": "parsed"}
    assert _get_content_variants("https://example.com/file.ttl||ttl|none|sha256hash|12345") == {}
    assert _get_content_variants("https://example.com/file.ttl") == {}

    with pytest.raises(BadArgumentException):
        _get_content_variants("https://example.com/file.ttl|invalidformat")


def test_distribution_cases():
    cases = [
        "https://example.org/file.yml|lang=en_type=parsed|json|none|abc123:45678",
        "https://example.org/file.json||json|none|def456:123",
        "https://example.org/file.ttl|lang=de|ttl|bz2|789abc:9876",
    ]

    for distribution in cases:
        cvs, file_format, compression, checksum, size = get_file_info(distribution)
        recreated = create_distribution(
            distribution.split("|")[0],
            cvs,
            file_format,
            compression,
            (checksum, size),
        )
        assert recreated == distribution


def test_empty_cvs():
    checksum = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    size = 59986
    dst = [
        create_distribution(
            url=EXAMPLE_URL,
            cvs={},
            file_format="yml",
            compression="none",
            sha256_length_tuple=(checksum, size),
        )
    ]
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
                        "byteSize": size,
                        "sha256sum": checksum,
                    }
                ],
            },
        ],
    }

    assert dataset == correct_dataset
