"""Exercise download redirects against a local HTTP server."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from databusclient.api.download import _download_file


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
            if self.path == "/entry/file.ttl":
                self.send_response(302)
                self.send_header("Location", redirect_location)
            else:
                self.send_response(200)
            self.end_headers()

        def do_GET(self):
            requested_paths.append(self.path)
            if self.path == "/entry/file.ttl":
                self.send_response(302)
                self.send_header("Location", redirect_location)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        host = f"127.0.0.1:{server.server_port}"
        base = f"http://{host}"
        redirect_location = location.format(base=base, host=host)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            _download_file(f"{base}/entry/file.ttl", localDir=str(tmp_path))
        finally:
            server.shutdown()
            thread.join()

    # The GET starts at the Databus file URL, so Databus counts the download (#135).
    assert requested_paths == ["/entry/file.ttl", expected_path]
    assert (tmp_path / "file.ttl").read_bytes() == content


@pytest.mark.parametrize("protected_host", ["databus", "source"])
def test_api_key_is_sent_only_to_the_host_that_requires_it(tmp_path, protected_host):
    """127.0.0.1 plays the Databus and localhost the source server: two hostnames."""
    content = b"<urn:s> <urn:p> <urn:o> .\n"
    gets = []

    class Handler(BaseHTTPRequestHandler):
        def _route(self, send_body):
            on_databus = self.headers["Host"].startswith("127.0.0.1")
            protected = on_databus == (protected_host == "databus")
            key = self.headers.get("X-API-KEY")
            if send_body:
                gets.append((on_databus, key))
            if on_databus and protected_host == "source":
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{port}/file.ttl")
                self.end_headers()
            elif protected and key != "secret":
                self.send_response(401)
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                if send_body:
                    self.wfile.write(content)

        def do_HEAD(self):
            self._route(send_body=False)

        def do_GET(self):
            self._route(send_body=True)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        port = server.server_port
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            _download_file(
                f"http://127.0.0.1:{port}/file.ttl",
                localDir=str(tmp_path),
                databus_key="secret",
            )
        finally:
            server.shutdown()
            thread.join()

    if protected_host == "databus":
        assert gets == [(True, "secret")]
    else:
        # Databus sees the GET (and counts it) without the key; only the source gets it.
        assert gets == [(True, None), (False, "secret")]
    assert (tmp_path / "file.ttl").read_bytes() == content


def test_cookie_set_by_a_redirect_is_sent_on_the_next_hop(tmp_path):
    """The source sets a session cookie on a redirect and requires it for the file."""
    content = b"<urn:s> <urn:p> <urn:o> .\n"
    gets = []

    class Handler(BaseHTTPRequestHandler):
        def _route(self, send_body):
            on_databus = self.headers["Host"].startswith("127.0.0.1")
            if send_body:
                gets.append((on_databus, self.path))
            if on_databus:
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{port}/start")
                self.end_headers()
            elif self.path == "/start":
                self.send_response(302)
                self.send_header("Set-Cookie", "session=ok; Path=/")
                self.send_header("Location", "/file.ttl")
                self.end_headers()
            elif self.headers.get("Cookie") != "session=ok":
                self.send_response(401)
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                if send_body:
                    self.wfile.write(content)

        def do_HEAD(self):
            self._route(send_body=False)

        def do_GET(self):
            self._route(send_body=True)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        port = server.server_port
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            _download_file(f"http://127.0.0.1:{port}/file.ttl", localDir=str(tmp_path))
        finally:
            server.shutdown()
            thread.join()

    assert gets == [(True, "/file.ttl"), (False, "/start"), (False, "/file.ttl")]
    assert (tmp_path / "file.ttl").read_bytes() == content


def test_cookie_deleted_by_a_later_redirect_is_not_sent(tmp_path):
    """A redirect that expires a cookie must remove it from the following hops."""
    content = b"<urn:s> <urn:p> <urn:o> .\n"
    cookies_seen = []

    class Handler(BaseHTTPRequestHandler):
        def _route(self, send_body):
            if send_body:
                cookies_seen.append((self.path, self.headers.get("Cookie")))
            if self.path == "/file.ttl" and self.headers["Host"].startswith("127.0.0.1"):
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{port}/login")
                self.end_headers()
            elif self.path == "/login":
                self.send_response(302)
                self.send_header("Set-Cookie", "session=old; Path=/")
                self.send_header("Location", "/logout")
                self.end_headers()
            elif self.path == "/logout":
                self.send_response(302)
                self.send_header("Set-Cookie", "session=; Max-Age=0; Path=/")
                self.send_header("Location", "/data.ttl")
                self.end_headers()
            elif self.headers.get("Cookie"):
                self.send_response(400)
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                if send_body:
                    self.wfile.write(content)

        def do_HEAD(self):
            self._route(send_body=False)

        def do_GET(self):
            self._route(send_body=True)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        port = server.server_port
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            _download_file(f"http://127.0.0.1:{port}/file.ttl", localDir=str(tmp_path))
        finally:
            server.shutdown()
            thread.join()

    assert cookies_seen[-1] == ("/data.ttl", None)
    assert (tmp_path / "file.ttl").read_bytes() == content
