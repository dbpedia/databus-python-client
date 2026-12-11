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



@pytest.mark.parametrize(
    ("old", "new", "stripped"),
    [
        ("https://a.org/x", "https://b.org/x", True),
        ("https://a.org/x", "https://a.org:8443/x", True),
        ("https://a.org/x", "http://a.org/x", True),
        ("http://a.org/x", "https://a.org/x", False),
        ("https://a.org/x", "https://a.org/y", False),
    ],
)
def test_databus_session_rebuild_auth(old, new, stripped):
    import requests
    from databusclient.api.utils import _DatabusSession

    session = _DatabusSession()
    req = requests.Request("GET", new, headers={"X-API-KEY": "k"}).prepare()
    resp = requests.Response()
    resp.request = requests.Request("GET", old).prepare()
    session.rebuild_auth(req, resp)
    assert ("X-API-KEY" in req.headers) is (not stripped)


def test_download_strips_api_key_on_cross_origin_redirect(tmp_path, monkeypatch):
    """Vector 1: X-API-KEY must be stripped when a protected Databus redirects cross-origin."""
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    content = b"data"
    received_headers = []

    class ThirdPartyHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            received_headers.append(self.headers.get("X-API-KEY"))
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), ThirdPartyHandler) as srv_b:
        port_b = srv_b.server_port

        class ProtectedDatabusHandler(BaseHTTPRequestHandler):
            def _handle(self):
                if self.headers.get("X-API-KEY") != "SECRET_KEY":
                    self.send_response(401)
                    self.end_headers()
                    return
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{port_b}/data.ttl")
                self.end_headers()

            do_HEAD = do_GET = _handle

            def log_message(self, format, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), ProtectedDatabusHandler) as srv_a:
            port_a = srv_a.server_port
            t_a = Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.01})
            t_b = Thread(target=srv_b.serve_forever, kwargs={"poll_interval": 0.01})
            t_a.start()
            t_b.start()
            try:
                _download_file(
                    f"http://127.0.0.1:{port_a}/acc/grp/art/1.0/data.ttl",
                    localDir=str(tmp_path),
                    databus_key="SECRET_KEY",
                )
            finally:
                srv_a.shutdown()
                srv_b.shutdown()
                t_a.join()
                t_b.join()

    assert received_headers == [None]
    downloaded = list(tmp_path.rglob("data.ttl"))
    assert len(downloaded) == 1 and downloaded[0].read_bytes() == content


def test_download_preserves_api_key_on_same_origin_redirect(tmp_path, monkeypatch):
    """Same-origin redirects must still forward X-API-KEY."""
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    content = b"same-origin-data"
    get_keys = []

    class SameOriginHandler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            if self.headers.get("X-API-KEY") != "SECRET_KEY":
                self.send_response(401)
                self.end_headers()
                return
            if self.path == "/acc/grp/art/1.0/data.ttl":
                self.send_response(302)
                self.send_header("Location", "/storage/data.ttl")
            else:
                self.send_response(200)
            self.end_headers()

        def do_GET(self):
            if self.path == "/acc/grp/art/1.0/data.ttl":
                if self.headers.get("X-API-KEY") != "SECRET_KEY":
                    self.send_response(401)
                    self.end_headers()
                    return
                self.send_response(302)
                self.send_header("Location", "/storage/data.ttl")
                self.end_headers()
                return
            get_keys.append(self.headers.get("X-API-KEY"))
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), SameOriginHandler) as server:
        port = server.server_port
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            _download_file(
                f"http://127.0.0.1:{port}/acc/grp/art/1.0/data.ttl",
                localDir=str(tmp_path),
                databus_key="SECRET_KEY",
            )
        finally:
            server.shutdown()
            thread.join()

    assert get_keys == ["SECRET_KEY"]
    downloaded = list(tmp_path.rglob("data.ttl"))
    assert len(downloaded) == 1 and downloaded[0].read_bytes() == content


def test_jsonld_and_collection_strip_api_key_on_cross_origin_redirect(monkeypatch):
    """fetch_databus_jsonld, _get_sparql_query_of_collection, and _query_sparql_endpoint strip X-API-KEY cross-origin."""
    from databusclient.api.download import (
        _get_sparql_query_of_collection,
        _query_sparql_endpoint,
    )
    from databusclient.api.utils import fetch_databus_jsonld

    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    origin_keys = []
    received = []

    class ThirdPartyHandler(BaseHTTPRequestHandler):
        def _handle(self):
            received.append(self.headers.get("X-API-KEY"))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        do_GET = do_POST = _handle

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), ThirdPartyHandler) as srv_b:
        port_b = srv_b.server_port

        class RedirectHandler(BaseHTTPRequestHandler):
            def _handle(self):
                origin_keys.append(self.headers.get("X-API-KEY"))
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{port_b}/target")
                self.end_headers()

            do_GET = do_POST = _handle

            def log_message(self, format, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler) as srv_a:
            port_a = srv_a.server_port
            t_a = Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.01})
            t_b = Thread(target=srv_b.serve_forever, kwargs={"poll_interval": 0.01})
            t_a.start()
            t_b.start()
            try:
                fetch_databus_jsonld(f"http://127.0.0.1:{port_a}/res", databus_key="SECRET_KEY")
                _get_sparql_query_of_collection(f"http://127.0.0.1:{port_a}/col", databus_key="SECRET_KEY")
                _query_sparql_endpoint(f"http://127.0.0.1:{port_a}/sparql", "SELECT * WHERE {}", databus_key="SECRET_KEY")
            finally:
                srv_a.shutdown()
                srv_b.shutdown()
                t_a.join()
                t_b.join()

    assert origin_keys == ["SECRET_KEY", "SECRET_KEY", "SECRET_KEY"]
    assert received == [None, None, None]
