import bz2
import gzip
from pathlib import Path

import pytest
from databusclient.api.download import _convert_compression_format


def test_failed_decompression_preserves_existing_target(tmp_path: Path) -> None:
    existing_target = tmp_path / "data.nt"
    original_bytes = b'<http://example.org/s> <http://example.org/p> "valid" .\n'
    existing_target.write_bytes(original_bytes)

    corrupt_gz = tmp_path / "data.nt.gz"
    corrupt_gz.write_bytes(b"not-a-valid-gzip-stream")

    with pytest.raises(RuntimeError, match="Decompression failed"):
        _convert_compression_format(str(corrupt_gz), str(existing_target), "gz", "none")

    assert existing_target.exists()
    assert existing_target.read_bytes() == original_bytes
    assert corrupt_gz.exists()
    assert [p.name for p in tmp_path.iterdir() if p.suffix == ".tmp"] == []


def test_failed_conversion_preserves_existing_target(tmp_path: Path) -> None:
    existing_target = tmp_path / "data.nt.bz2"
    original_bytes = bz2.compress(b"original valid payload\n")
    existing_target.write_bytes(original_bytes)

    corrupt_gz = tmp_path / "data.nt.gz"
    corrupt_gz.write_bytes(b"corrupt-gzip-data")

    with pytest.raises(RuntimeError, match="Compression conversion failed"):
        _convert_compression_format(str(corrupt_gz), str(existing_target), "gz", "bz2")

    assert existing_target.exists()
    assert existing_target.read_bytes() == original_bytes
    assert corrupt_gz.exists()
    assert [p.name for p in tmp_path.iterdir() if p.suffix == ".tmp"] == []


def test_successful_decompression_and_conversion(tmp_path: Path) -> None:
    payload = (
        b"<http://example.org/a> <http://example.org/b> <http://example.org/c> .\n"
    )

    src_gz = tmp_path / "ok.nt.gz"
    src_gz.write_bytes(gzip.compress(payload))
    dst_nt = tmp_path / "ok.nt"
    _convert_compression_format(str(src_gz), str(dst_nt), "gz", "none")
    assert dst_nt.read_bytes() == payload
    assert not src_gz.exists()

    src_gz2 = tmp_path / "ok2.nt.gz"
    src_gz2.write_bytes(gzip.compress(payload))
    dst_bz2 = tmp_path / "ok2.nt.bz2"
    _convert_compression_format(str(src_gz2), str(dst_bz2), "gz", "bz2")
    assert bz2.decompress(dst_bz2.read_bytes()) == payload
    assert not src_gz2.exists()
