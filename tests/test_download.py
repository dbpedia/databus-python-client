"""Download Tests"""

import bz2
import errno
import gzip
import json
import lzma
import os
import shutil
from pathlib import Path

import pytest
import requests
from click.testing import CliRunner
from rdflib import Graph, Literal, URIRef

from databusclient.api.download import download as api_download
from databusclient.cli import app

# TODO: overall test structure not great, needs refactoring

DEFAULT_ENDPOINT = "https://databus.dbpedia.org/sparql"
TEST_QUERY = """
PREFIX dcat: <http://www.w3.org/ns/dcat#>
SELECT ?file
WHERE {
  ?file dcat:downloadURL ?url ;
        dcat:byteSize ?size .
  FILTER(STRSTARTS(STR(?file), "https://databus.dbpedia.org/dbpedia/"))
  FILTER(xsd:integer(?size) < 104857600)
}
LIMIT 10
"""
TEST_COLLECTION = (
    "https://databus.dbpedia.org/dbpedia/collections/dbpedia-snapshot-2022-12"
)


class FakeGetResp:
    status_code = 200
    url = None

    def __init__(self, content: bytes):
        self.content = content
        self.headers = {"content-length": str(len(content))}

    def iter_content(self, block_size):
        yield self.content

    def raise_for_status(self):
        return None


def _mock_download(monkeypatch, contents_by_url):
    monkeypatch.setattr(
        "requests.get",
        lambda url, *a, **k: FakeGetResp(contents_by_url[url]),
    )


def test_with_query():
    api_download("tmp", DEFAULT_ENDPOINT, [TEST_QUERY])


@pytest.mark.skip(
    reason="Live collection download is long-running and flakes on network timeouts"
)
@pytest.mark.skip(
    reason="Integration test: requires live databus.dbpedia.org connection"
)
def test_with_collection():
    api_download("tmp", DEFAULT_ENDPOINT, [TEST_COLLECTION])


def test_404_records_failed_manifest_entry(monkeypatch):
    from databusclient.manifest.context import ManifestContext
    import databusclient.api.download as dl

    class FakeGetResp:
        status_code = 404
        url = None
        headers = {"content-length": "0"}

        def raise_for_status(self):
            import requests
            raise requests.exceptions.HTTPError(response=self)

    monkeypatch.setattr("requests.get", lambda *a, **k: FakeGetResp())

    ctx = ManifestContext(command="download")
    dl._download_file("https://databus.dbpedia.org/account/notexisting", localDir=".", manifest_context=ctx)

    assert len(ctx.files) == 1
    assert ctx.files[0]["status"] == "failed"
    assert ctx.files[0]["error_message"] == "404 Not Found"


def test_default_download_creates_no_graph_file(monkeypatch, tmp_path):
    import databusclient.api.download as dl

    url = "https://example.org/data.ttl"
    _mock_download(monkeypatch, {url: b"<s> <p> <o> .\n"})

    dl._download_file(url, localDir=str(tmp_path))

    assert (tmp_path / "data.ttl").exists()
    assert not (tmp_path / "data.ttl.graph").exists()


def test_graph_mode_creates_sidecar_with_exact_final_filename_and_url(
    monkeypatch, tmp_path
):
    import databusclient.api.download as dl

    url = "https://example.org/mappingbased-objects_lang=en.ttl.bz2"
    _mock_download(monkeypatch, {url: b"compressed bytes are not inspected"})

    dl._download_file(url, localDir=str(tmp_path), graph_mode="download-url")

    downloaded = tmp_path / "mappingbased-objects_lang=en.ttl.bz2"
    sidecar = tmp_path / "mappingbased-objects_lang=en.ttl.bz2.graph"
    assert downloaded.exists()
    assert sidecar.exists()
    assert sidecar.read_text(encoding="utf-8") == url


def test_graph_mode_multiple_downloads_each_get_correct_url(monkeypatch, tmp_path):
    import databusclient.api.download as dl

    urls = ["https://example.org/a.ttl", "https://example.org/b.ttl"]
    _mock_download(monkeypatch, {urls[0]: b"a", urls[1]: b"b"})

    dl._download_files(urls, str(tmp_path), graph_mode="download-url")

    assert (tmp_path / "a.ttl.graph").read_text(encoding="utf-8") == urls[0]
    assert (tmp_path / "b.ttl.graph").read_text(encoding="utf-8") == urls[1]


def test_failed_download_does_not_create_graph_sidecar(monkeypatch, tmp_path):
    import databusclient.api.download as dl

    class FakeGet404Resp:
        status_code = 404
        url = None
        headers = {"content-length": "0"}

        def raise_for_status(self):
            import requests

            raise requests.exceptions.HTTPError(response=self)

    monkeypatch.setattr("requests.get", lambda *a, **k: FakeGet404Resp())

    dl._download_file(
        "https://example.org/missing.ttl",
        localDir=str(tmp_path),
        graph_mode="download-url",
    )

    assert not (tmp_path / "missing.ttl").exists()
    assert not (tmp_path / "missing.ttl.graph").exists()


def test_invalid_graph_mode_value_is_rejected_by_cli():
    result = CliRunner().invoke(
        app,
        ["download", "https://example.org/data.ttl", "--graph-mode", "invalid"],
    )

    assert result.exit_code != 0
    assert "Invalid value for '--graph-mode'" in result.output


def test_cli_manifest_records_graph_mode(monkeypatch, tmp_path):
    import json

    captured = {}

    def fake_download(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr("databusclient.cli.api_download", fake_download)
    manifest_path = tmp_path / "download.jsonld"

    result = CliRunner().invoke(
        app,
        [
            "download",
            "https://example.org/data.ttl",
            "--graph-mode",
            "download-url",
            "--manifest",
            str(manifest_path),
        ],
    )

    assert result.exit_code == 0
    assert captured["graph_mode"] == "download-url"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["dbus:replayParams"]["graph_mode"] == "download-url"


def test_cli_reports_redirected_download_timeout_without_traceback(monkeypatch):
    request = requests.Request(
        "GET", "https://data.dbpedia.org/repo/example/data.ttl"
    ).prepare()

    def timeout(**_kwargs):
        raise requests.exceptions.ConnectTimeout(request=request)

    monkeypatch.setattr("databusclient.cli.api_download", timeout)

    result = CliRunner().invoke(
        app, ["download", "https://databus.dbpedia.org/example/data.ttl"]
    )

    assert result.exit_code == 1
    assert (
        "Error: Could not connect to data.dbpedia.org: "
        "the request timed out."
    ) in result.output
    assert "Traceback" not in result.output


def test_cli_reports_connection_failure_without_traceback(monkeypatch):
    request = requests.Request("GET", "https://files.example.org/data.ttl").prepare()

    def connection_error(**_kwargs):
        raise requests.exceptions.ConnectionError(request=request)

    monkeypatch.setattr("databusclient.cli.api_download", connection_error)

    result = CliRunner().invoke(
        app, ["download", "https://databus.dbpedia.org/example/data.ttl"]
    )

    assert result.exit_code == 1
    assert "Error: Could not connect to files.example.org." in result.output
    assert "Check the server address and your network connection." in result.output
    assert "Traceback" not in result.output


def test_converted_output_gets_graph_sidecar_at_final_path(monkeypatch, tmp_path):
    import databusclient.api.download as dl

    url = "https://example.org/data.ttl.bz2"
    _mock_download(monkeypatch, {url: bz2.compress(b"<s> <p> <o> .\n")})

    dl._download_file(
        url,
        localDir=str(tmp_path),
        compression="none",
        graph_mode="download-url",
    )

    assert (tmp_path / "data.ttl").exists()
    assert not (tmp_path / "data.ttl.bz2").exists()
    assert not (tmp_path / "data.ttl.bz2.graph").exists()
    assert (tmp_path / "data.ttl.graph").read_text(encoding="utf-8") == url


QUAD_DOWNLOAD_PATH = "account/group/artifact/2026.12.08"
QUAD_DOWNLOAD_URL = f"https://example.org/{QUAD_DOWNLOAD_PATH}"
QUAD_DOWNLOAD_BODY = (
    b'<urn:example:a> <urn:example:p> "alpha" <https://example.org/graphs/alpha> .\n'
    b'<urn:example:b> <urn:example:p> "beta" <https://example.org/graphs/beta> .\n'
)


@pytest.mark.parametrize(
    ("source_codec", "requested_codec", "output_codec"),
    [
        (None, "gz", "gz"),
        (None, "bz2", "bz2"),
        (None, "xz", "xz"),
        ("gz", None, "gz"),
        ("gz", "gz", "gz"),
        ("xz", "bz2", "bz2"),
        ("gz", "none", None),
        (None, None, None),
    ],
)
def test_cli_compresses_each_graph_after_quad_split(
    monkeypatch, tmp_path, source_codec, requested_codec, output_codec
):
    codecs = {"bz2": bz2, "gz": gzip, "xz": lzma}
    filename = f"data.nq.{source_codec}" if source_codec else "data.nq"
    url = f"{QUAD_DOWNLOAD_URL}/{filename}"
    body = QUAD_DOWNLOAD_BODY
    if source_codec:
        body = codecs[source_codec].compress(body)
    _mock_download(monkeypatch, {url: body})

    manifest_path = tmp_path / "download.jsonld"
    args = [
        "download", url, "--localdir", str(tmp_path), "--format", "ttl",
        "--graph-mode", "download-url", "--manifest", str(manifest_path),
    ]
    if requested_codec is not None:
        args += ["--compression", requested_codec]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, (result.output, result.exception)

    download_dir = tmp_path / QUAD_DOWNLOAD_PATH
    assert sorted(p.name for p in download_dir.iterdir()) == ["data"]
    split_dir = download_dir / "data"
    extension = f".ttl.{output_codec}" if output_codec else ".ttl"
    expected_names = []
    for graph_name, subject in (("alpha", "a"), ("beta", "b")):
        name = f"{graph_name}{extension}"
        payload = (split_dir / name).read_bytes()
        if output_codec == "gz":
            assert not payload[3] & 0x08  # No original filename in the gzip header.
        if output_codec:
            payload = codecs[output_codec].decompress(payload)
        graph = Graph().parse(data=payload, format="turtle")
        assert set(graph) == {
            (URIRef(f"urn:example:{subject}"), URIRef("urn:example:p"), Literal(graph_name))
        }
        assert (split_dir / f"{name}.graph").read_text(encoding="utf-8") == url
        expected_names.extend([name, f"{name}.graph"])
    assert sorted(p.name for p in split_dir.iterdir()) == sorted(expected_names)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    (entry,) = manifest["dataid:distribution"]["dataid:file"]
    assert entry["dcat:downloadURL"] == url
    assert entry["dbus:status"] == "success"
    assert entry["dataid:byteSize"] == len(body)


@pytest.mark.skipif(not hasattr(os, "pathconf"), reason="requires a filesystem path limit")
@pytest.mark.parametrize(
    ("compression", "with_sidecars", "collision"),
    [
        (None, False, False),
        ("gz", False, False),
        ("bz2", True, False),
        ("gz", False, True),
        ("bz2", True, True),
    ],
)
def test_cli_split_fits_deep_destination(
    monkeypatch, tmp_path, compression, with_sidecars, collision
):
    path_max = os.pathconf(tmp_path, "PC_PATH_MAX")
    if path_max == -1:
        pytest.skip("the filesystem has no reported path limit")

    extension = f".ttl.{compression}" if compression else ".ttl"
    relative_output = Path(QUAD_DOWNLOAD_PATH) / "data" / f"a{extension}"
    if with_sidecars:
        relative_output = relative_output.with_name(relative_output.name + ".graph")

    local_dir = tmp_path
    while (remaining := path_max - 1 - len(os.fsencode(local_dir / relative_output))) > 1:
        local_dir /= "d" * min(remaining - 1, 120)

    split_dir = local_dir / QUAD_DOWNLOAD_PATH / "data"
    alpha_name = "a"
    existing_files = {}
    if collision:
        split_dir.mkdir(parents=True)
        existing_files[f"a{extension}"] = b"previous output"
        alpha_name = "0"
        if with_sidecars:
            existing_files[f"0{extension}.graph"] = b"previous sidecar"
            alpha_name = "1"
        for name, contents in existing_files.items():
            (split_dir / name).write_bytes(contents)

    url = f"{QUAD_DOWNLOAD_URL}/data.nq"
    body = QUAD_DOWNLOAD_BODY.replace(b"/alpha>", b"/a>").replace(b"/beta>", b"/b>")
    _mock_download(monkeypatch, {url: body})
    args = ["download", url, "--localdir", str(local_dir), "--format", "ttl"]
    if compression:
        args += ["--compression", compression]
    if with_sidecars:
        args += ["--graph-mode", "download-url"]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, (result.output, result.exception)

    expected_names = list(existing_files)
    codecs = {"gz": gzip, "bz2": bz2}
    for name, literal in ((alpha_name, "alpha"), ("b", "beta")):
        path = split_dir / f"{name}{extension}"
        payload = path.read_bytes()
        if compression:
            payload = codecs[compression].decompress(payload)
        assert list(Graph().parse(data=payload, format="turtle").objects()) == [Literal(literal)]
        expected_names.append(path.name)
        if with_sidecars:
            sidecar = path.with_name(path.name + ".graph")
            assert sidecar.read_text(encoding="utf-8") == url
            expected_names.append(sidecar.name)
    for name, contents in existing_files.items():
        assert (split_dir / name).read_bytes() == contents
    assert sorted(p.name for p in split_dir.iterdir()) == sorted(expected_names)
    assert list(split_dir.parent.iterdir()) == [split_dir]


def test_cli_compresses_a_default_graph_without_renaming_it(monkeypatch, tmp_path):
    import databusclient.api.download as dl

    url = f"{QUAD_DOWNLOAD_URL}/data.jsonld"
    _mock_download(
        monkeypatch, {url: b'{"@id": "urn:example:a", "urn:example:p": "default"}'}
    )
    monkeypatch.chdir(tmp_path)
    split_dir = tmp_path / "out" / QUAD_DOWNLOAD_PATH / "data"
    convert_file = dl.convert_file

    def check_staging_path(input_file, output_dir, *args, split_output_path, **kwargs):
        def check_graph_path(stem, extension):
            path = split_output_path(stem, extension)
            assert Path(path).resolve().parent == split_dir
            return path

        return convert_file(
            input_file, output_dir, *args, split_output_path=check_graph_path, **kwargs
        )

    monkeypatch.setattr(dl, "convert_file", check_staging_path)
    result = CliRunner().invoke(
        app,
        ["download", url, "--localdir", "./out", "--format", "ttl", "--compression", "gz"],
    )
    assert result.exit_code == 0, (result.output, result.exception)
    assert sorted(p.name for p in split_dir.iterdir()) == ["default_graph.ttl.gz"]
    payload = gzip.decompress((split_dir / "default_graph.ttl.gz").read_bytes())
    assert set(Graph().parse(data=payload, format="turtle")) == {
        (URIRef("urn:example:a"), URIRef("urn:example:p"), Literal("default"))
    }


def test_cli_split_preserves_existing_outputs_and_sidecars(monkeypatch, tmp_path):
    url = f"{QUAD_DOWNLOAD_URL}/data.nq"
    _mock_download(monkeypatch, {url: QUAD_DOWNLOAD_BODY})
    split_dir = tmp_path / QUAD_DOWNLOAD_PATH / "data"
    split_dir.mkdir(parents=True)
    existing_data = gzip.compress(b"existing output")
    (split_dir / "alpha.ttl.gz").write_bytes(existing_data)
    (split_dir / "alpha.ttl.gz.graph").write_text("first download", encoding="utf-8")
    (split_dir / "alpha_1.ttl.gz").write_bytes(existing_data)
    (split_dir / "beta.ttl.gz.graph").write_text("second download", encoding="utf-8")
    (split_dir / "~0").write_bytes(b"reserved by another download")

    result = CliRunner().invoke(
        app,
        [
            "download", url, "--localdir", str(tmp_path), "--format", "ttl",
            "--compression", "gz", "--graph-mode", "download-url",
        ],
    )
    assert result.exit_code == 0, (result.output, result.exception)
    assert (split_dir / "alpha.ttl.gz").read_bytes() == existing_data
    assert (split_dir / "alpha_1.ttl.gz").read_bytes() == existing_data
    assert not (split_dir / "alpha_1.ttl.gz.graph").exists()
    assert (split_dir / "alpha.ttl.gz.graph").read_text(encoding="utf-8") == "first download"
    assert (split_dir / "beta.ttl.gz.graph").read_text(encoding="utf-8") == "second download"
    assert not (split_dir / "beta.ttl.gz").exists()
    assert (split_dir / "~0").read_bytes() == b"reserved by another download"
    for graph_name, suffix in (("alpha", 2), ("beta", 1)):
        output = split_dir / f"{graph_name}_{suffix}.ttl.gz"
        assert f"Published graph file: {output}" in result.output.splitlines()
        graph = Graph().parse(data=gzip.decompress(output.read_bytes()), format="turtle")
        assert list(graph.objects()) == [Literal(graph_name)]
        assert (split_dir / f"{output.name}.graph").read_text(encoding="utf-8") == url


@pytest.mark.parametrize("failure_step", ["compression", "publication"])
def test_cli_split_failure_preserves_source_and_earlier_outputs(
    monkeypatch, tmp_path, failure_step
):
    url = f"{QUAD_DOWNLOAD_URL}/data.nq.gz"
    body = gzip.compress(QUAD_DOWNLOAD_BODY)
    _mock_download(monkeypatch, {url: body})
    download_dir = tmp_path / QUAD_DOWNLOAD_PATH
    split_dir = download_dir / "data"
    split_dir.mkdir(parents=True)
    existing_path = split_dir / "alpha.ttl.gz"
    existing_path.write_bytes(b"previous output")
    manifest_path = tmp_path / "download.jsonld"

    copyfileobj = shutil.copyfileobj
    replace = os.replace
    message = f"test {failure_step} failure"
    write_count = 0
    sidecar_count = 0

    def fail_second_compression(source, target):
        nonlocal write_count
        if isinstance(target, gzip.GzipFile):
            write_count += 1
            if write_count == 2:
                target.write(b"partial output")
                raise OSError(message)
        return copyfileobj(source, target)

    def fail_second_sidecar(source, destination):
        nonlocal sidecar_count
        if destination.endswith(".graph"):
            sidecar_count += 1
            if sidecar_count == 2:
                raise OSError(message)
        return replace(source, destination)

    if failure_step == "compression":
        monkeypatch.setattr(shutil, "copyfileobj", fail_second_compression)
    else:
        monkeypatch.setattr(os, "replace", fail_second_sidecar)
    result = CliRunner().invoke(
        app,
        [
            "download", url, "--localdir", str(tmp_path), "--format", "ttl",
            "--graph-mode", "download-url", "--manifest", str(manifest_path),
        ],
    )
    assert isinstance(result.exception, OSError)
    assert str(result.exception) == message
    assert "Published graph file:" not in result.output
    assert (download_dir / "data.nq.gz").read_bytes() == body
    assert sorted(p.name for p in download_dir.iterdir()) == ["data", "data.nq.gz"]
    assert list(split_dir.iterdir()) == [existing_path]
    assert existing_path.read_bytes() == b"previous output"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["dataid:distribution"]["dataid:file"] == []
    assert manifest["dbus:operationError"]["dbus:errorMessage"] == message


def test_cli_removes_decompressed_scratch_before_recompressing(monkeypatch, tmp_path):
    url = f"{QUAD_DOWNLOAD_URL}/data.ttl.gz"
    body = gzip.compress(b'<urn:example:a> <urn:example:p> "alpha" .\n')
    _mock_download(monkeypatch, {url: body})
    download_dir = tmp_path / QUAD_DOWNLOAD_PATH
    gzip_open = gzip.open

    def check_scratch_cleanup(filename, mode):
        if mode == "wb":
            assert sorted(p.name for p in download_dir.iterdir()) == [
                "data.nt",
                "data.ttl.gz",
            ]
            assert (download_dir / "data.ttl.gz").read_bytes() == body
        return gzip_open(filename, mode)

    monkeypatch.setattr(gzip, "open", check_scratch_cleanup)
    result = CliRunner().invoke(
        app, ["download", url, "--localdir", str(tmp_path), "--format", "nt"]
    )
    assert result.exit_code == 0, (result.output, result.exception)
    assert [p.name for p in download_dir.iterdir()] == ["data.nt.gz"]
    payload = gzip.decompress((download_dir / "data.nt.gz").read_bytes())
    assert set(Graph().parse(data=payload, format="nt")) == {
        (URIRef("urn:example:a"), URIRef("urn:example:p"), Literal("alpha"))
    }


@pytest.mark.skipif(not hasattr(os, "pathconf"), reason="requires a filesystem name limit")
@pytest.mark.parametrize(
    ("compression", "with_sidecars", "duplicate", "existing_count"),
    [
        ("gz", False, False, 0),
        ("bz2", True, False, 0),
        ("gz", False, True, 0),
        ("gz", True, False, 10),
    ],
)
def test_cli_split_fits_complete_filenames(
    monkeypatch, tmp_path, compression, with_sidecars, duplicate, existing_count
):
    url = f"{QUAD_DOWNLOAD_URL}/data.nq"
    split_dir = tmp_path / QUAD_DOWNLOAD_PATH / "data"
    split_dir.mkdir(parents=True)
    name_max = os.pathconf(split_dir, "PC_NAME_MAX")
    if name_max == -1:
        pytest.skip("the filesystem has no reported filename limit")
    extension = f".ttl.{compression}"
    stem_budget = name_max - len(extension) - (len(".graph") if with_sidecars else 0)
    stem = "a" * (stem_budget if duplicate else stem_budget + 1)
    body = f'<urn:example:a> <urn:example:p> "alpha" <https://example.org/one/{stem}> .\n'
    if duplicate:
        body += f'<urn:example:b> <urn:example:p> "beta" <https://example.org/two/{stem}> .\n'
    _mock_download(monkeypatch, {url: body.encode()})

    existing_paths = []
    for index in range(existing_count):
        number = f"_{index}" if index else ""
        name = "a" * (stem_budget - len(number)) + number + extension
        path = split_dir / name
        path.write_bytes(b"existing")
        existing_paths.append(path)

    args = ["download", url, "--localdir", str(tmp_path), "--format", "ttl"]
    args += ["--compression", compression]
    if with_sidecars:
        args += ["--graph-mode", "download-url"]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, (result.output, result.exception)

    decompress = gzip.decompress if compression == "gz" else bz2.decompress
    expected_counters = [0, 1] if duplicate else [existing_count]
    expected_literals = {Literal("alpha")}
    if duplicate:
        expected_literals.add(Literal("beta"))
    actual_literals = set()
    expected_entries = existing_count
    for index in expected_counters:
        number = f"_{index}" if index else ""
        name = "a" * (stem_budget - len(number)) + number + extension
        path = split_dir / name
        graph = Graph().parse(data=decompress(path.read_bytes()), format="turtle")
        actual_literals.update(graph.objects())
        assert f"Published graph file: {path}" in result.output.splitlines()
        expected_entries += 1
        if with_sidecars:
            assert (split_dir / f"{name}.graph").read_text(encoding="utf-8") == url
            expected_entries += 1
    assert actual_literals == expected_literals
    assert len(list(split_dir.iterdir())) == expected_entries
    for path in existing_paths:
        assert path.read_bytes() == b"existing"


@pytest.mark.skipif(not hasattr(os, "pathconf"), reason="requires a POSIX filename probe")
def test_cli_split_fits_unicode_filenames(monkeypatch, tmp_path):
    stem = "é" * 124 + "a"
    split_dir = tmp_path / QUAD_DOWNLOAD_PATH / "data"
    split_dir.mkdir(parents=True)
    for length in range(len(stem), 0, -1):
        path = split_dir / f"{stem[:length]}.ttl.gz"
        try:
            path.touch(exist_ok=False)
        except OSError as error:
            if error.errno != errno.ENAMETOOLONG:
                raise
        else:
            path.unlink()
            break
    else:
        pytest.fail("No Unicode filename prefix fits in the output directory")

    url = f"{QUAD_DOWNLOAD_URL}/data.nq"
    body = f'<urn:example:a> <urn:example:p> "alpha" <https://example.org/one/{stem}> .\n'
    _mock_download(monkeypatch, {url: body.encode()})
    result = CliRunner().invoke(
        app,
        ["download", url, "--localdir", str(tmp_path), "--format", "ttl", "--compression", "gz"],
    )
    assert result.exit_code == 0, (result.output, result.exception)
    assert set(Graph().parse(data=gzip.decompress(path.read_bytes()), format="turtle").objects()) == {
        Literal("alpha")
    }
