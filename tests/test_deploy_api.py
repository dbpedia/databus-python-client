"""Offline unit tests for databusclient/api/deploy.py."""

import hashlib
import json
import types

import pytest
import requests
from databusclient.api import deploy as depmod

VALID_SHA256 = "a" * 64
VERSION_ID = "https://databus.dbpedia.org/acc/group/artifact/2024.01.01"


# ---------------------------------------------------------------------------
# _get_filetype_definition
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "distribution_str, expected",
    [
        ("https://example.org/file.ttl|lang=en|ttl|gz|abc:10", ("ttl", "gz")),
        ("https://example.org/file.ttl|lang=en|ttl|abc:10", ("ttl", None)),
        ("https://example.org/file.ttl|lang=en|ttl|gz", ("ttl", "gz")),
        ("https://example.org/file.ttl|lang=en|abc:10", (None, None)),
        ("https://example.org/file.ttl|lang=en|ttl", ("ttl", None)),
        ("https://example.org/file.ttl|lang=en", (None, None)),
        ("https://example.org/file.ttl", (None, None)),
    ],
)
def test_get_filetype_definition_variants(distribution_str, expected):
    assert depmod._get_filetype_definition(distribution_str) == expected


# ---------------------------------------------------------------------------
# _get_extensions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "distribution_str, expected",
    [
        (
            "https://example.org/data|lang=en|ttl|gz|abc:10",
            (".ttl.gz", "ttl", "gz"),
        ),
        (
            "https://example.org/data|lang=en|ttl|abc:10",
            (".ttl", "ttl", "none"),
        ),
        (
            "https://example.org/path/data.ttl.gz#frag|lang=en",
            (".ttl.gz", "ttl", "gz"),
        ),
        (
            "https://example.org/path/data.nt|lang=en",
            (".nt", "nt", "none"),
        ),
        (
            "https://example.org/path/datafile",
            ("", "file", "none"),
        ),
    ],
)
def test_get_extensions(distribution_str, expected):
    assert depmod._get_extensions(distribution_str) == expected


# ---------------------------------------------------------------------------
# _get_file_stats
# ---------------------------------------------------------------------------


def test_get_file_stats_returns_none_when_absent():
    assert depmod._get_file_stats("https://example.org/data.ttl") == (None, None)
    assert depmod._get_file_stats("https://example.org/data.ttl|lang=en|ttl") == (
        None,
        None,
    )


def test_get_file_stats_parses_checksum_and_length():
    assert depmod._get_file_stats(
        f"https://example.org/data.ttl|{VALID_SHA256}:42"
    ) == (
        VALID_SHA256,
        42,
    )


def test_get_file_stats_rejects_extra_colon():
    with pytest.raises(ValueError, match="Too many values"):
        depmod._get_file_stats("https://example.org/data.ttl|a:b:c")


# ---------------------------------------------------------------------------
# _load_file_stats
# ---------------------------------------------------------------------------


def test_load_file_stats_computes_sha256_and_length(monkeypatch):
    payload = b"hello databus"

    def fake_get(url, timeout):
        assert url == "https://example.org/data.ttl"
        assert timeout == 30
        return types.SimpleNamespace(status_code=200, content=payload)

    monkeypatch.setattr(depmod.requests, "get", fake_get)

    sha, size = depmod._load_file_stats("https://example.org/data.ttl")

    assert sha == hashlib.sha256(payload).hexdigest()
    assert size == len(payload)


def test_load_file_stats_raises_on_http_error(monkeypatch):
    fake_resp = types.SimpleNamespace(status_code=404, content=b"not found")
    monkeypatch.setattr(depmod.requests, "get", lambda url, timeout: fake_resp)

    with pytest.raises(requests.exceptions.RequestException) as exc_info:
        depmod._load_file_stats("https://example.org/missing.ttl")

    assert exc_info.value.response is fake_resp


# ---------------------------------------------------------------------------
# get_file_info
# ---------------------------------------------------------------------------


def test_get_file_info_uses_inline_stats_without_downloading(monkeypatch):
    monkeypatch.setattr(
        depmod,
        "_load_file_stats",
        lambda url: pytest.fail("_load_file_stats should not be called"),
    )

    result = depmod.get_file_info(
        f"https://example.org/data.ttl.gz|lang=en|ttl|gz|{VALID_SHA256}:128"
    )

    assert result == ({"lang": "en"}, "ttl", "gz", VALID_SHA256, 128)


def test_get_file_info_fetches_stats_when_missing(monkeypatch):
    fetched = []

    def fake_load(url):
        fetched.append(url)
        return VALID_SHA256, 256

    monkeypatch.setattr(depmod, "_load_file_stats", fake_load)

    result = depmod.get_file_info("https://example.org/data.ttl|lang=en")

    assert fetched == ["https://example.org/data.ttl"]
    assert result == ({"lang": "en"}, "ttl", "none", VALID_SHA256, 256)


def test_get_file_info_prints_when_debug_enabled(monkeypatch, capsys):
    monkeypatch.setattr(depmod, "_debug", True)

    depmod.get_file_info(f"https://example.org/data.ttl|lang=en|{VALID_SHA256}:10")

    assert "DEBUG" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# create_distribution & create_distributions_from_metadata
# ---------------------------------------------------------------------------


def test_create_distribution_builds_expected_string():
    result = depmod.create_distribution(
        url="https://example.org/data.ttl",
        cvs={"lang": "en", "type": "parsed"},
        file_format="ttl",
        compression="gz",
        sha256_length_tuple=(VALID_SHA256, 99),
    )
    assert result == (
        f"https://example.org/data.ttl|lang=en_type=parsed|ttl|gz|{VALID_SHA256}:99"
    )


def test_create_distribution_omits_optional_fields():
    result = depmod.create_distribution(
        url="https://example.org/data.ttl",
        cvs={"lang": "en"},
    )
    assert result == "https://example.org/data.ttl|lang=en"


def test_create_distributions_from_metadata_valid():
    metadata = [
        {
            "url": "https://example.org/a.ttl.gz",
            "checksum": VALID_SHA256,
            "size": 100,
            "file_format": "ttl",
            "compression": "gz",
        },
        {
            "url": "https://example.org/b.nt",
            "checksum": "0123456789abcdef" * 4,
            "size": 50,
        },
    ]

    result = depmod.create_distributions_from_metadata(metadata)

    assert result == [
        f"https://example.org/a.ttl.gz|count=0|ttl|gz|{VALID_SHA256}:100",
        f"https://example.org/b.nt|count=1|{'0123456789abcdef' * 4}:50",
    ]


def test_create_distributions_from_metadata_missing_keys():
    with pytest.raises(ValueError, match="missing required keys"):
        depmod.create_distributions_from_metadata([{"url": "https://example.org/a"}])


@pytest.mark.parametrize("bad_size", [0, -5, "10"])
def test_create_distributions_from_metadata_invalid_size(bad_size):
    entry = {
        "url": "https://example.org/a.ttl",
        "checksum": VALID_SHA256,
        "size": bad_size,
    }
    with pytest.raises(ValueError, match="Invalid size"):
        depmod.create_distributions_from_metadata([entry])


@pytest.mark.parametrize("bad_checksum", ["short", "z" * 64, 12345])
def test_create_distributions_from_metadata_invalid_checksum(bad_checksum):
    entry = {
        "url": "https://example.org/a.ttl",
        "checksum": bad_checksum,
        "size": 10,
    }
    with pytest.raises(ValueError, match="Invalid checksum"):
        depmod.create_distributions_from_metadata([entry])


# ---------------------------------------------------------------------------
# create_dataset
# ---------------------------------------------------------------------------


def test_create_dataset_rejects_short_version_id():
    with pytest.raises(depmod.BadArgumentException, match="Invalid version_id format"):
        depmod.create_dataset(
            version_id="https://databus.dbpedia.org/acc",
            artifact_version_title="Title",
            artifact_version_abstract="Abstract",
            artifact_version_description="Description",
            license_url="https://creativecommons.org/licenses/by/4.0/",
            distributions=[],
        )


def test_create_dataset_rejects_multiple_files_without_cvs():
    dists = [
        f"https://example.org/a.ttl||{VALID_SHA256}:10",
        f"https://example.org/b.ttl||{VALID_SHA256}:20",
    ]
    with pytest.raises(depmod.BadArgumentException, match="content variants"):
        depmod.create_dataset(
            version_id=VERSION_ID,
            artifact_version_title="Title",
            artifact_version_abstract="Abstract",
            artifact_version_description="Description",
            license_url="https://creativecommons.org/licenses/by/4.0/",
            distributions=dists,
        )


def test_create_dataset_minimal_and_partial_group_omits_group_graph():
    dataset = depmod.create_dataset(
        version_id=f"{VERSION_ID}/",
        artifact_version_title="My Title",
        artifact_version_abstract="My Abstract",
        artifact_version_description="My Description",
        license_url="https://creativecommons.org/licenses/by/4.0/",
        distributions=[f"https://example.org/a.ttl||{VALID_SHA256}:10"],
        group_title="Only Title",
        group_abstract="Only Abstract",
    )

    assert dataset["@context"] == "https://downloads.dbpedia.org/databus/context.jsonld"
    assert [g["@type"] for g in dataset["@graph"]] == [
        "Artifact",
        ["Version", "Dataset"],
    ]
    artifact_graph, version_graph = dataset["@graph"]
    assert artifact_graph["@id"] == "https://databus.dbpedia.org/acc/group/artifact"
    assert version_graph["@id"] == VERSION_ID
    assert version_graph["hasVersion"] == "2024.01.01"
    assert "attribution" not in version_graph
    assert "wasDerivedFrom" not in version_graph
    assert version_graph["distribution"] == [
        {
            "@type": "Part",
            "formatExtension": "ttl",
            "compression": "none",
            "downloadURL": "https://example.org/a.ttl",
            "byteSize": 10,
            "sha256sum": VALID_SHA256,
        }
    ]


def test_create_dataset_includes_group_optional_fields_and_cvs():
    dataset = depmod.create_dataset(
        version_id=VERSION_ID,
        artifact_version_title="My Title",
        artifact_version_abstract="My Abstract",
        artifact_version_description="My Description",
        license_url="https://creativecommons.org/licenses/by/4.0/",
        distributions=[f"https://example.org/a.ttl|lang=en|{VALID_SHA256}:10"],
        attribution="Someone",
        derived_from="https://example.org/source",
        group_title="Group Title",
        group_abstract="Group Abstract",
        group_description="Group Description",
    )

    assert [g["@type"] for g in dataset["@graph"]] == [
        "Group",
        "Artifact",
        ["Version", "Dataset"],
    ]
    group_graph, _, version_graph = dataset["@graph"]
    assert group_graph == {
        "@id": "https://databus.dbpedia.org/acc/group",
        "@type": "Group",
        "title": "Group Title",
        "abstract": "Group Abstract",
        "description": "Group Description",
    }
    assert version_graph["attribution"] == "Someone"
    assert version_graph["wasDerivedFrom"] == "https://example.org/source"
    assert version_graph["distribution"][0]["dcv:lang"] == "en"


# ---------------------------------------------------------------------------
# deploy
# ---------------------------------------------------------------------------


def _sample_dataid():
    return {
        "@context": "https://downloads.dbpedia.org/databus/context.jsonld",
        "@graph": [{"@id": VERSION_ID, "@type": ["Version", "Dataset"]}],
    }


def test_deploy_posts_json_with_query_params_and_headers(monkeypatch):
    captured = {}

    def fake_post(url, data, headers, timeout):
        captured["url"] = url
        captured["data"] = data
        captured["headers"] = headers
        captured["timeout"] = timeout
        return types.SimpleNamespace(status_code=200, text="OK")

    monkeypatch.setattr(depmod.requests, "post", fake_post)
    dataid = _sample_dataid()

    depmod.deploy(
        dataid,
        api_key="my-api-key",
        verify_parts=True,
        log_level=depmod.DeployLogLevel.info,
    )

    assert captured["url"] == (
        "https://databus.dbpedia.org/api/publish?verify-parts=true&log-level=info"
    )
    assert json.loads(captured["data"]) == dataid
    assert captured["headers"] == {
        "X-API-KEY": "my-api-key",
        "Content-Type": "application/json",
    }
    assert captured["timeout"] == 30


@pytest.mark.parametrize(
    "bad_dataid",
    [
        {},
        {"@graph": []},
        {"@graph": [None]},
    ],
)
def test_deploy_invalid_dataid_raises_deploy_error(bad_dataid):
    with pytest.raises(depmod.DeployError, match="Invalid dataid structure"):
        depmod.deploy(bad_dataid, api_key="key")


def test_deploy_non_200_response_raises_deploy_error(monkeypatch):
    monkeypatch.setattr(
        depmod.requests,
        "post",
        lambda *a, **k: types.SimpleNamespace(status_code=500, text="server error"),
    )

    with pytest.raises(depmod.DeployError, match="server error"):
        depmod.deploy(_sample_dataid(), api_key="key")


def test_deploy_debug_prints_request_and_response(monkeypatch, capsys):
    monkeypatch.setattr(
        depmod.requests,
        "post",
        lambda *a, **k: types.SimpleNamespace(status_code=200, text="published ok"),
    )

    depmod.deploy(_sample_dataid(), api_key="key", debug=True)

    out = capsys.readouterr().out
    assert f"Trying submitting data to {VERSION_ID}:" in out
    assert "published ok" in out


# ---------------------------------------------------------------------------
# deploy_from_metadata
# ---------------------------------------------------------------------------


def test_deploy_from_metadata_orchestrates_and_prints_summary(monkeypatch, capsys):
    captured = {}

    def fake_deploy(dataset, api_key):
        captured["dataset"] = dataset
        captured["api_key"] = api_key

    monkeypatch.setattr(depmod, "deploy", fake_deploy)
    metadata = [
        {
            "url": "https://example.org/a.ttl",
            "checksum": VALID_SHA256,
            "size": 12,
        }
    ]

    depmod.deploy_from_metadata(
        metadata=metadata,
        version_id=VERSION_ID,
        artifact_version_title="Title",
        artifact_version_abstract="Abstract",
        artifact_version_description="Description",
        license_url="https://creativecommons.org/licenses/by/4.0/",
        apikey="my-key",
    )

    assert captured["api_key"] == "my-key"
    assert captured["dataset"]["@graph"][-1]["@id"] == VERSION_ID
    assert captured["dataset"]["@graph"][-1]["distribution"][0]["sha256sum"] == (
        VALID_SHA256
    )

    out = capsys.readouterr().out
    assert f"Deploying dataset version: {VERSION_ID}" in out
    assert f"Successfully deployed to {VERSION_ID}" in out
    assert "Deployed 1 file(s):" in out
    assert "  - https://example.org/a.ttl" in out
