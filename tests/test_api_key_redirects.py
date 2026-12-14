"""Verify X-API-KEY is stripped on cross-origin redirects in metadata/SPARQL helpers."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from databusclient.api.download import _get_sparql_query_of_collection
from databusclient.api.utils import fetch_databus_jsonld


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


def test_fetch_databus_jsonld_strips_api_key_on_cross_origin_redirect() -> None:
    origin_headers = []
    target_headers = []

    class OriginHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            origin_headers.append(self.headers.get("X-API-KEY"))
            if self.path == "/same-origin":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"@id": "same"}')
                return
            if self.path == "/to-same":
                self.send_response(302)
                self.send_header("Location", "/same-origin")
                self.end_headers()
                return
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{target_port}/external")
            self.end_headers()

        def log_message(self, *args):
            pass

    class TargetHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            target_headers.append(self.headers.get("X-API-KEY"))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"@id": "external"}')

        def log_message(self, *args):
            pass

    with serve(OriginHandler) as origin_port, serve(TargetHandler) as target_port:
        res_same = fetch_databus_jsonld(
            f"http://127.0.0.1:{origin_port}/to-same", databus_key="secret-key"
        )
        res_ext = fetch_databus_jsonld(
            f"http://127.0.0.1:{origin_port}/to-ext", databus_key="secret-key"
        )

    assert res_same == '{"@id": "same"}'
    assert res_ext == '{"@id": "external"}'
    assert origin_headers == ["secret-key", "secret-key", "secret-key"]
    assert target_headers == [None]


def test_get_sparql_query_of_collection_strips_api_key_on_cross_origin_redirect() -> (
    None
):
    origin_headers = []
    target_headers = []

    class OriginHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            origin_headers.append(self.headers.get("X-API-KEY"))
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{target_port}/sparql")
            self.end_headers()

        def log_message(self, *args):
            pass

    class TargetHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            target_headers.append(self.headers.get("X-API-KEY"))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"SELECT * WHERE { ?s ?p ?o }")

        def log_message(self, *args):
            pass

    with serve(OriginHandler) as origin_port, serve(TargetHandler) as target_port:
        query = _get_sparql_query_of_collection(
            f"http://127.0.0.1:{origin_port}/collection", databus_key="secret-key"
        )

    assert query == "SELECT * WHERE { ?s ?p ?o }"
    assert origin_headers == ["secret-key"]
    assert target_headers == [None]
