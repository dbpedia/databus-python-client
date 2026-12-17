"""Quad -> CSV/TSV conversion must not drop triples in the default graph."""

import csv

import pytest

from databusclient.filehandling.format import convert_file

NAME = "http://xmlns.com/foaf/0.1/name"


def _convert(tmp_path, filename, content, target="csv"):
    source = tmp_path / filename
    source.write_text(content, encoding="utf-8")
    output = tmp_path / f"out.{target}"
    convert_file(str(source), str(output), target)
    with open(output, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter="\t" if target == "tsv" else ","))


@pytest.mark.parametrize("target", ["csv", "tsv"])
def test_plain_jsonld_keeps_its_triples(tmp_path, target):
    rows = _convert(
        tmp_path,
        "people.jsonld",
        '{"@id": "https://example.org/alice", "%s": "Alice"}' % NAME,
        target,
    )
    assert rows == [
        {"resource": "https://example.org/alice", "graph": "", NAME: "Alice"}
    ]


def test_default_and_named_graphs_are_both_kept(tmp_path):
    rows = _convert(
        tmp_path,
        "mixed.nq",
        f'<https://example.org/alice> <{NAME}> "Alice" .\n'
        f'<https://example.org/bob> <{NAME}> "Bob" <https://example.org/g1> .\n',
    )
    assert sorted((r["resource"], r["graph"], r[NAME]) for r in rows) == [
        ("https://example.org/alice", "", "Alice"),
        ("https://example.org/bob", "https://example.org/g1", "Bob"),
    ]


def test_same_subject_in_default_and_named_graph_stays_separate(tmp_path):
    rows = _convert(
        tmp_path,
        "same.nq",
        f'<https://example.org/alice> <{NAME}> "Alice" .\n'
        f'<https://example.org/alice> <{NAME}> "Alicia" <https://example.org/g1> .\n',
    )
    assert sorted((r["graph"], r[NAME]) for r in rows) == [
        ("", "Alice"),
        ("https://example.org/g1", "Alicia"),
    ]
