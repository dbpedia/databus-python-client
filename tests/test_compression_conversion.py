"""Tests for on-the-fly compression conversion feature"""

import os
import gzip
import bz2
import errno
import lzma
import stat
import struct
import sys
import tempfile
import pytest
from databusclient.api.download import (
    _detect_compression_format,
    _should_convert_compression,
    _get_converted_filename,
    _convert_compression_format,
)


def test_detect_compression_format():
    """Test compression format detection from filenames"""
    assert _detect_compression_format("file.txt.bz2") == "bz2"
    assert _detect_compression_format("file.txt.gz") == "gz"
    assert _detect_compression_format("file.txt.xz") == "xz"
    assert _detect_compression_format("file.txt") is None
    assert _detect_compression_format("FILE.TXT.GZ") == "gz"  # case insensitive


def test_should_convert_compression():
    """Test file compression conversion decision logic.

    With --compression, source format is auto-detected from the file extension.
    All compressed files are converted to the target format regardless of their
    source compression format (no convert_from filter).
    """
    # No conversion target specified
    should_convert, source = _should_convert_compression("file.txt.bz2", None)
    assert should_convert is False
    assert source is None

    # Uncompressed file with compression target — should now compress it
    should_convert, source = _should_convert_compression("file.txt", "gz")
    assert should_convert is True
    assert source is None  # source is None when input is uncompressed

    # Same source and target — skip (no-op)
    should_convert, source = _should_convert_compression("file.txt.gz", "gz")
    assert should_convert is False
    assert source is None

    # bz2 -> gz: should convert, source auto-detected
    should_convert, source = _should_convert_compression("file.txt.bz2", "gz")
    assert should_convert is True
    assert source == "bz2"

    # xz -> gz: should convert regardless of source format (no filter)
    should_convert, source = _should_convert_compression("file.txt.xz", "gz")
    assert should_convert is True
    assert source == "xz"

    # gz -> bz2: should convert
    should_convert, source = _should_convert_compression("file.txt.gz", "bz2")
    assert should_convert is True
    assert source == "gz"


def test_get_converted_filename():
    """Test filename conversion"""
    assert _get_converted_filename("data.txt.bz2", "bz2", "gz") == "data.txt.gz"
    assert _get_converted_filename("data.txt.gz", "gz", "xz") == "data.txt.xz"
    assert _get_converted_filename("data.txt.xz", "xz", "bz2") == "data.txt.bz2"


def test_convert_compression_format():
    """Test actual compression format conversion"""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create test data
        test_data = b"This is test data for compression conversion " * 100

        # Create a bz2 file
        bz2_file = os.path.join(tmpdir, "test.txt.bz2")
        with bz2.open(bz2_file, "wb") as f:
            f.write(test_data)

        # Convert bz2 to gz
        gz_file = os.path.join(tmpdir, "test.txt.gz")
        _convert_compression_format(bz2_file, gz_file, "bz2", "gz")

        # Verify the original file was removed
        assert not os.path.exists(bz2_file)

        # Verify the new file exists and contains the same data
        assert os.path.exists(gz_file)
        with gzip.open(gz_file, "rb") as f:
            decompressed = f.read()
        assert decompressed == test_data


def test_convert_gz_to_xz():
    """Test conversion from gzip to xz"""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create test data
        test_data = b"Conversion test: gz to xz format" * 50

        # Create a gz file
        gz_file = os.path.join(tmpdir, "test.txt.gz")
        with gzip.open(gz_file, "wb") as f:
            f.write(test_data)

        # Convert gz to xz, replacing an existing destination.
        xz_file = os.path.join(tmpdir, "test.txt.xz")
        with lzma.open(xz_file, "wb") as f:
            f.write(b"previous output")
        _convert_compression_format(gz_file, xz_file, "gz", "xz")

        # Verify conversion
        assert not os.path.exists(gz_file)
        assert os.path.exists(xz_file)
        with lzma.open(xz_file, "rb") as f:
            decompressed = f.read()
        assert decompressed == test_data


def test_convert_xz_to_bz2():
    """Test conversion from xz to bz2"""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create test data
        test_data = b"XZ to BZ2 compression conversion test" * 75

        # Create an xz file
        xz_file = os.path.join(tmpdir, "test.txt.xz")
        with lzma.open(xz_file, "wb") as f:
            f.write(test_data)

        # Convert xz to bz2
        bz2_file = os.path.join(tmpdir, "test.txt.bz2")
        _convert_compression_format(xz_file, bz2_file, "xz", "bz2")

        # Verify conversion
        assert not os.path.exists(xz_file)
        assert os.path.exists(bz2_file)
        with bz2.open(bz2_file, "rb") as f:
            decompressed = f.read()
        assert decompressed == test_data


def test_case_insensitive_filename_conversion():
    """Test that uppercase extensions are handled correctly (addresses PR feedback)"""
    # Test uppercase extension matching
    assert _get_converted_filename("FILE.BZ2", "bz2", "gz") == "FILE.gz"
    assert _get_converted_filename("data.GZ", "gz", "xz") == "data.xz"
    assert _get_converted_filename("archive.XZ", "xz", "bz2") == "archive.bz2"

    # Test mixed case
    assert _get_converted_filename("File.Bz2", "bz2", "gz") == "File.gz"


def test_invalid_source_format_validation():
    """Test that invalid source format raises ValueError (addresses PR feedback)"""
    with tempfile.TemporaryDirectory() as tmpdir:
        source_file = os.path.join(tmpdir, "test.zip")
        target_file = os.path.join(tmpdir, "test.gz")

        # Create a dummy file
        with open(source_file, "wb") as f:
            f.write(b"test data")

        # Should raise ValueError for unsupported format
        with pytest.raises(ValueError, match="Unsupported source compression format"):
            _convert_compression_format(source_file, target_file, "zip", "gz")


def test_invalid_target_format_validation():
    """Test that invalid target format raises ValueError (addresses PR feedback)"""
    with tempfile.TemporaryDirectory() as tmpdir:
        source_file = os.path.join(tmpdir, "test.gz")
        target_file = os.path.join(tmpdir, "test.rar")

        # Create a valid gz file
        test_data = b"test data"
        with gzip.open(source_file, "wb") as f:
            f.write(test_data)

        # Should raise ValueError for unsupported format
        with pytest.raises(ValueError, match="Unsupported target compression format"):
            _convert_compression_format(source_file, target_file, "gz", "rar")


def test_corrupted_file_handling():
    """Test that corrupted files are handled gracefully and target file is cleaned up"""
    with tempfile.TemporaryDirectory() as tmpdir:
        source_file = os.path.join(tmpdir, "corrupted.bz2")
        target_file = os.path.join(tmpdir, "target.gz")

        # Create a file with .bz2 extension but invalid content
        with open(source_file, "wb") as f:
            f.write(b"This is not valid bz2 compressed data")

        # Should raise RuntimeError
        with pytest.raises(RuntimeError, match="Compression conversion failed"):
            _convert_compression_format(source_file, target_file, "bz2", "gz")

        # Verify target file was cleaned up
        assert not os.path.exists(target_file)


@pytest.mark.parametrize(
    ("target_format", "target_name"),
    [("none", "data.nt"), ("xz", "data.nt.xz")],
)
@pytest.mark.parametrize(
    "source_bytes",
    [
        pytest.param(b"invalid gzip data", id="invalid-header"),
        # The payload exceeds the copy buffer, so some output is written first.
        pytest.param(gzip.compress(b"test data" * 300_000)[:-4], id="truncated-trailer"),
    ],
)
def test_failed_compression_conversion_preserves_existing_destination(
    tmp_path, target_format, target_name, source_bytes
):
    source_file = tmp_path / "data.nt.gz"
    target_file = tmp_path / target_name
    original_bytes = b"existing output"
    source_file.write_bytes(source_bytes)
    target_file.write_bytes(original_bytes)

    with pytest.raises(RuntimeError, match="^(Decompression|Compression conversion) failed:"):
        _convert_compression_format(str(source_file), str(target_file), "gz", target_format)

    assert source_file.exists()
    assert target_file.exists(), "Compression failure deleted the existing destination"
    assert target_file.read_bytes() == original_bytes
    assert set(tmp_path.iterdir()) == {source_file, target_file}


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX file permissions")
@pytest.mark.parametrize(
    "existing_mode", [0o600, 0o664, None], ids=["private", "group-writable", "new-file"]
)
def test_compression_conversion_preserves_destination_mode(tmp_path, existing_mode):
    source_file = tmp_path / "data.nt.gz"
    target_file = tmp_path / "data.nt"
    source_file.write_bytes(gzip.compress(b"replacement data"))

    expected_mode = stat.S_IMODE(source_file.stat().st_mode)
    if existing_mode is not None:
        target_file.write_bytes(b"previous data")
        target_file.chmod(existing_mode)
        expected_mode = existing_mode

    _convert_compression_format(str(source_file), str(target_file), "gz", "none")

    assert target_file.read_bytes() == b"replacement data"
    assert stat.S_IMODE(target_file.stat().st_mode) == expected_mode


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX file ownership")
@pytest.mark.parametrize("deny_chown", [False, True], ids=["success", "denied"])
def test_compression_conversion_preserves_destination_group(tmp_path, monkeypatch, deny_chown):
    source_file = tmp_path / "data.nt.gz"
    target_file = tmp_path / "data.nt"
    source_file.write_bytes(gzip.compress(b"replacement data"))
    target_file.write_bytes(b"previous data")

    default_group = target_file.stat().st_gid
    destination_group = next((group for group in os.getgroups() if group != default_group), None)
    if destination_group is None:
        pytest.skip("Requires a supplementary group for the destination")
    os.chown(target_file, -1, destination_group)
    target_file.chmod(0o640)
    original_owner = target_file.stat().st_uid

    if deny_chown:
        def deny_change(path, uid, gid):
            assert uid == -1
            assert gid == destination_group
            raise PermissionError(errno.EPERM, "Cannot restore destination group", path)

        monkeypatch.setattr(os, "chown", deny_change)
        with pytest.raises(RuntimeError, match="Cannot restore destination group"):
            _convert_compression_format(str(source_file), str(target_file), "gz", "none")
        assert target_file.read_bytes() == b"previous data"
        assert set(tmp_path.iterdir()) == {source_file, target_file}
    else:
        _convert_compression_format(str(source_file), str(target_file), "gz", "none")
        assert target_file.read_bytes() == b"replacement data"
        assert not source_file.exists()

    final_stat = target_file.stat()
    assert final_stat.st_uid == original_owner
    assert final_stat.st_gid == destination_group
    assert stat.S_IMODE(final_stat.st_mode) == 0o640


@pytest.mark.skipif(sys.platform != "linux", reason="Requires Linux POSIX ACL attributes")
@pytest.mark.parametrize("scenario", ["existing-acl", "no-acl", "new-file"])
def test_compression_conversion_preserves_linux_access_acl(tmp_path, scenario):
    source_file = tmp_path / "data.nt.gz"
    target_file = tmp_path / "data.nt"
    source_file.write_bytes(gzip.compress(b"replacement data"))
    if scenario != "new-file":
        target_file.write_bytes(b"previous data")

    # Linux's POSIX ACL xattr uses a version header and tag, mode, ID entries.
    no_id = 0xFFFFFFFF
    entries = [
        (0x01, 0o6, no_id),  # Owner
        (0x02, 0o0, 4242),  # Named user with no access
        (0x04, 0o0, no_id),  # Group
        (0x10, 0o0, no_id),  # Mask
        (0x20, 0o4, no_id),  # Other
    ]
    acl = struct.pack("<I", 2) + b"".join(struct.pack("<HHI", *entry) for entry in entries)
    access_acl = "system.posix_acl_access"
    try:
        if scenario == "existing-acl":
            os.setxattr(target_file, access_acl, acl)
        else:
            os.setxattr(tmp_path, "system.posix_acl_default", acl)
    except OSError as exc:
        if exc.errno == errno.ENOTSUP:
            pytest.skip("Filesystem does not support POSIX ACLs")
        raise

    _convert_compression_format(str(source_file), str(target_file), "gz", "none")

    assert target_file.read_bytes() == b"replacement data"
    if scenario == "no-acl":
        with pytest.raises(OSError) as error:
            os.getxattr(target_file, access_acl)
        assert error.value.errno == errno.ENODATA
    else:
        assert os.getxattr(target_file, access_acl) == acl


def test_should_convert_compression_none_on_compressed():
    """--compression none on a compressed file: should convert, source detected."""
    should_convert, source = _should_convert_compression("file.txt.bz2", "none")
    assert should_convert is True
    assert source == "bz2"


def test_should_convert_compression_none_on_uncompressed():
    """--compression none on an uncompressed file: nothing to do."""
    should_convert, source = _should_convert_compression("file.txt", "none")
    assert should_convert is False
    assert source is None


def test_get_converted_filename_none_strips_extension():
    """--compression none: strips compression extension, adds nothing."""
    assert _get_converted_filename("data.txt.bz2", "bz2", "none") == "data.txt"
    assert _get_converted_filename("data.txt.gz", "gz", "none") == "data.txt"
    assert _get_converted_filename("data.txt.xz", "xz", "none") == "data.txt"


def test_decompress_bz2_to_plain():
    """--compression none on bz2 file decompresses to plain file via _convert_compression_format."""
    with tempfile.TemporaryDirectory() as tmpdir:
        test_data = b"Decompression test data" * 50

        bz2_file = os.path.join(tmpdir, "test.txt.bz2")
        with bz2.open(bz2_file, "wb") as f:
            f.write(test_data)

        plain_file = os.path.join(tmpdir, "test.txt")
        with open(plain_file, "wb") as f:
            f.write(b"previous output")
        _convert_compression_format(bz2_file, plain_file, "bz2", "none")

        assert not os.path.exists(bz2_file)
        assert os.path.exists(plain_file)
        with open(plain_file, "rb") as f:
            assert f.read() == test_data

if __name__ == "__main__":
    pytest.main([__file__, "-v"])