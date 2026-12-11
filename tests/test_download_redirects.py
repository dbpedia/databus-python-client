"""Exercise download redirects against a local HTTP server."""

from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from databusclient.api.download import _download_file


@contextmanager
def serve(handler):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(
    ("location", "expected_path"),
    [
        ("/data.ttl", "/data.ttl"),
        ("../data.ttl", "/data.ttl"),
        ("data.ttl", "/entry/data.ttl"),
        ("{base}/data.ttl", "/data.ttl"),
        ("//{host}/data.ttl", "/data.ttl"),
    ],
)
def test_download_resolves_redirect_location(tmp_path, location, expected_path):
    content = b"<urn:s> <urn:p> <urn:o> .\n"
    requested_paths = []

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            requested_paths.append(("HEAD", self.path))
            self.send_response(405)
            self.end_headers()

        def do_GET(self):
            requested_paths.append(("GET", self.path))
            if self.path == "/entry/file.ttl":
                self.send_response(307)
                self.send_header("Location", redirect_location)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    with serve(Handler) as port:
        host = f"127.0.0.1:{port}"
        base = f"http://{host}"
        redirect_location = location.format(base=base, host=host)
        _download_file(
            f"{base}/entry/file.ttl",
            localDir=str(tmp_path),
            validate_checksum=True,
            expected_checksum=sha256(content).hexdigest(),
        )

    assert requested_paths == [("GET", "/entry/file.ttl"), ("GET", expected_path)]
    assert (tmp_path / "file.ttl").read_bytes() == content


@pytest.mark.parametrize("protected_path", ["/file.ttl", "/protected"])
def test_download_scopes_api_key_across_redirects(tmp_path, protected_path):
    content = b"data"
    requests_seen = []
    counted_downloads = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            key = self.headers.get("X-API-KEY")
            requests_seen.append((self.path, key))
            if self.path == protected_path and key != "test-key":
                self.send_response(401)
                self.end_headers()
            elif self.path in redirects:
                if self.path == "/file.ttl":
                    counted_downloads.append(self.path)
                self.send_response(307)
                self.send_header("Location", redirects[self.path])
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    with serve(Handler) as source_port, serve(Handler) as target_port:
        source = f"http://127.0.0.1:{source_port}/file.ttl"
        target = f"http://127.0.0.1:{target_port}/protected"
        redirects = {
            "/file.ttl": target,
            "/protected": f"http://127.0.0.1:{source_port}/payload",
        }
        _download_file(source, localDir=str(tmp_path), databus_key="test-key")

    assert counted_downloads == ["/file.ttl"]
    if protected_path == "/file.ttl":
        assert requests_seen == [
            ("/file.ttl", None),
            ("/file.ttl", "test-key"),
            ("/protected", None),
            ("/payload", "test-key"),
        ]
    else:
        assert requests_seen == [
            ("/file.ttl", None),
            ("/protected", None),
            ("/protected", "test-key"),
            ("/payload", None),
        ]
    assert (tmp_path / "file.ttl").read_bytes() == content
