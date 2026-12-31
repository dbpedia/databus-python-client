"""Tests for converting a CSV/TSV made from RDF quads back to RDF triples."""

import pytest
from rdflib import Graph

from databusclient.filehandling.format import FORMAT_TO_EXTENSION, convert_file

NQUADS = """\
<http://ex.org/a> <http://ex.org/name> "Anna"@en <http://ex.org/graph/one> .
<http://ex.org/a> <http://ex.org/age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> <http://ex.org/graph/two> .
<http://ex.org/b> <http://ex.org/knows> <http://ex.org/a> <http://ex.org/graph/one> .
"""

# The same data without the graph names
NTRIPLES = """\
<http://ex.org/a> <http://ex.org/name> "Anna"@en .
<http://ex.org/a> <http://ex.org/age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex.org/b> <http://ex.org/knows> <http://ex.org/a> .
"""


@pytest.mark.parametrize("table_format", ["csv", "tsv"])
@pytest.mark.parametrize("rdf_format", ["ntriples", "turtle", "rdf-xml"])
def test_graph_column_is_not_a_predicate(tmp_path, table_format, rdf_format):
    source = tmp_path / "data.nq"
    source.write_text(NQUADS, encoding="utf-8")
    table = tmp_path / f"data.{table_format}"
    convert_file(str(source), str(table), table_format)
    assert "graph" in table.read_text(encoding="utf-8").splitlines()[0]

    result = tmp_path / f"result{FORMAT_TO_EXTENSION[rdf_format]}"
    convert_file(
        str(table), str(result), rdf_format, base_uri="http://ex.org/"
    )

    expected = Graph().parse(data=NTRIPLES, format="nt")
    assert set(Graph().parse(str(result))) == set(expected)


def test_predicate_uri_ending_in_graph_is_kept(tmp_path):
    table = tmp_path / "data.csv"
    table.write_text(
        "resource,http://ex.org/graph\nhttp://ex.org/a,x\n", encoding="utf-8"
    )

    result = tmp_path / "result.nt"
    convert_file(str(table), str(result), "nt", base_uri="http://ex.org/")

    assert result.read_text(encoding="utf-8").strip() == (
        '<http://ex.org/a> <http://ex.org/graph> "x" .'
    )
