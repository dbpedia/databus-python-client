"""Offline coverage for metadata inferred from remote deployment files."""

from hashlib import sha256
from unittest.mock import MagicMock, PropertyMock

import pytest
import requests

from databusclient.api.deploy import get_file_info


URL = "https://example.org/file.ttl.gz"


@pytest.fixture
def remote_file(monkeypatch):
    response = MagicMock(spec=requests.Response)
    type(response).content = PropertyMock(
        side_effect=AssertionError("deployment metadata must not buffer the response")
    )
    response.status_code = 200
    response.__enter__.return_value = response
    get = MagicMock(return_value=response)
    monkeypatch.setattr(requests, "get", get)
    return get, response


@pytest.mark.parametrize("chunks", [[], [b"first chunk", b"second chunk"]])
def test_inferred_file_metadata_uses_streamed_bytes(remote_file, chunks):
    get, response = remote_file
    response.iter_content.return_value = iter(chunks)
    payload = b"".join(chunks)

    assert get_file_info(URL) == (
        {},
        "ttl",
        "gz",
        sha256(payload).hexdigest(),
        len(payload),
    )

    get.assert_called_once_with(URL, stream=True, timeout=30)
    response.__exit__.assert_called_once_with(None, None, None)


def test_failed_metadata_request_closes_response_without_reading_body(remote_file):
    _, response = remote_file
    response.status_code = 404

    with pytest.raises(requests.exceptions.RequestException) as error:
        get_file_info(URL)

    assert error.value.response is response
    response.iter_content.assert_not_called()
    response.__exit__.assert_called_once()


def test_interrupted_metadata_stream_closes_response(remote_file):
    _, response = remote_file

    def interrupted_chunks(*args, **kwargs):
        yield b"partial body"
        raise requests.exceptions.ChunkedEncodingError("connection interrupted")

    response.iter_content.side_effect = interrupted_chunks

    with pytest.raises(requests.exceptions.ChunkedEncodingError, match="interrupted"):
        get_file_info(URL)

    response.__exit__.assert_called_once()
