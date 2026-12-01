"""Verify that only a complete, validated transfer replaces a download."""

from hashlib import sha256
from unittest.mock import Mock

import pytest
import requests

from databusclient.api.download import _download_file


URL = "https://example.org/file.nt"
PAYLOAD = b"new file"


@pytest.fixture
def response(monkeypatch):
    head = Mock(status_code=200, headers={})
    get = Mock(status_code=200, headers={"content-length": str(len(PAYLOAD))})
    get.iter_content.return_value = iter([PAYLOAD])
    monkeypatch.setattr(requests, "head", Mock(return_value=head))
    monkeypatch.setattr(requests, "get", Mock(return_value=get))
    return get


@pytest.mark.parametrize("existing_file", [False, True])
@pytest.mark.parametrize("failure", ["interruption", "length", "checksum"])
def test_failed_transfer_preserves_destination(
    tmp_path, response, existing_file, failure
):
    destination = tmp_path / "file.nt"
    if existing_file:
        destination.write_bytes(b"original file")

    if failure == "interruption":

        def interrupted_chunks(_chunk_size):
            yield PAYLOAD[:3]
            raise requests.exceptions.ChunkedEncodingError("connection interrupted")

        response.iter_content.side_effect = interrupted_chunks
        error = requests.exceptions.ChunkedEncodingError
        message = "connection interrupted"
    elif failure == "length":
        response.iter_content.return_value = iter([PAYLOAD[:3]])
        error = OSError
        message = "Content-Length"
    else:
        error = OSError
        message = "Checksum mismatch"

    with pytest.raises(error, match=message):
        _download_file(
            URL,
            str(tmp_path),
            validate_checksum=failure == "checksum",
            expected_checksum=sha256(b"different data").hexdigest(),
        )

    if existing_file:
        assert list(tmp_path.iterdir()) == [destination]
        assert destination.read_bytes() == b"original file"
    else:
        assert list(tmp_path.iterdir()) == []


def test_validated_transfer_replaces_destination(tmp_path, response):
    destination = tmp_path / "file.nt"
    destination.write_bytes(b"original file")

    _download_file(
        URL,
        str(tmp_path),
        validate_checksum=True,
        expected_checksum=sha256(PAYLOAD).hexdigest(),
    )

    assert list(tmp_path.iterdir()) == [destination]
    assert destination.read_bytes() == PAYLOAD
