"""TSV has no quoting: a '"' in a TSV value is part of the value."""

import pytest

from databusclient.filehandling.format import TSDHandler, convert_file


def _write(path, text):
    path.write_text(text, encoding="utf-8", newline="")
    return str(path)


def test_sparql_style_tsv_keeps_its_quotes(tmp_path):
    """SPARQL TSV results write literals as "Berlin"@en."""
    src = _write(
        tmp_path / "result.tsv",
        "city\tlabel\n"
        "<http://dbpedia.org/resource/Berlin>\t\"Berlin\"@en\n"
        "<http://dbpedia.org/resource/Rome>\t\"Roma\"@it\n",
    )

    assert TSDHandler().read(src, "tsv") == [
        ["city", "label"],
        ["<http://dbpedia.org/resource/Berlin>", '"Berlin"@en'],
        ["<http://dbpedia.org/resource/Rome>", '"Roma"@it'],
    ]


def test_unbalanced_quote_does_not_swallow_the_next_rows(tmp_path):
    src = _write(
        tmp_path / "data.tsv",
        'id\ttitle\n1\t"unterminated title\n2\tplain\n3\tlast\n',
    )

    assert TSDHandler().read(src, "tsv") == [
        ["id", "title"],
        ["1", '"unterminated title'],
        ["2", "plain"],
        ["3", "last"],
    ]


def test_tsv_to_csv_keeps_the_quotes_as_data(tmp_path):
    src = _write(tmp_path / "data.tsv", 'id\ttitle\n1\t"Hello" world\n')
    out = tmp_path / "data.csv"

    convert_file(src, str(out), "csv")

    rows = TSDHandler().read(str(out), "csv")
    assert rows == [["id", "title"], ["1", '"Hello" world']]


def test_tsv_is_written_without_csv_quoting(tmp_path):
    out = tmp_path / "out.tsv"

    TSDHandler().write([["label"], ['"Berlin"@en']], str(out), "tsv")

    assert out.read_bytes() == b'label\r\n"Berlin"@en\r\n'
    assert TSDHandler().read(str(out), "tsv") == [["label"], ['"Berlin"@en']]


@pytest.mark.parametrize("value", ["a\tb", "line 1\nline 2", "a\rb"])
def test_value_that_tsv_cannot_hold_is_rejected(tmp_path, value):
    out = tmp_path / "out.tsv"

    with pytest.raises(ValueError, match="TSV cannot hold"):
        TSDHandler().write([["v"], [value]], str(out), "tsv")

    assert not out.exists()


def test_csv_quoting_is_unchanged(tmp_path):
    out = tmp_path / "out.csv"
    rows = [["v"], ['Say "hi"'], ["a,b"], ["line 1\nline 2"]]

    TSDHandler().write(rows, str(out), "csv")

    assert TSDHandler().read(str(out), "csv") == rows
