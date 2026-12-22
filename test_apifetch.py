import json
import logging
import os
import sqlite3
import tempfile
import threading
import unittest
import urllib.parse
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import apifetch


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    hits: dict[str, int] = {}
    lock = threading.Lock()

    def log_message(self, fmt: str, *args: object) -> None:
        pass

    def _send(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        query = urllib.parse.parse_qs(parsed.query)
        with self.lock:
            self.hits[parsed.path] = self.hits.get(parsed.path, 0) + 1
            hit = self.hits[parsed.path]

        if parsed.path == "/ok":
            if self.headers.get("If-None-Match") == '"v1"':
                self._send(304, b"", {"ETag": '"v1"'})
            else:
                self._send(200, b'{"ok": true}', {"ETag": '"v1"'})
        elif parsed.path == "/plain":
            self._send(200, b'{"n": 1}')
        elif parsed.path == "/flaky":
            self._send(500, b'{"error":"boom"}') if hit <= 2 else self._send(200, b'{"ok": true}')
        elif parsed.path == "/always500":
            self._send(500, b'{"error":"boom"}')
        elif parsed.path == "/pages":
            page = int(query.get("page", ["1"])[0])
            body = {"items": [page]} if page <= 3 else {"items": []}
            self._send(200, json.dumps(body).encode())
        elif parsed.path == "/cursor":
            cursor = query.get("cursor", [None])[0]
            following = {None: "c2", "c2": "c3", "c3": None}
            items = {None: [1], "c2": [2], "c3": [3]}
            self._send(
                200,
                json.dumps({"items": items[cursor], "next": following[cursor]}).encode(),
            )
        elif parsed.path == "/offset":
            offset = int(query.get("offset", ["0"])[0])
            body = {"items": [offset]} if offset < 200 else {"items": []}
            self._send(200, json.dumps(body).encode())
        elif parsed.path == "/big":
            self._send(200, b"x" * 10000)
        elif parsed.path == "/auth":
            if self.headers.get("X-Token") == "secret":
                self._send(200, b'{"ok": true}')
            else:
                self._send(401, b'{"error":"unauthorized"}')
        else:
            self._send(404, b"{}")

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        self._send(200, body)


class PollerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.disable(logging.CRITICAL)
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        logging.disable(logging.NOTSET)

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        Handler.hits = {}

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def make_config(self, endpoint: dict, **top: object) -> apifetch.Config:
        data: dict[str, object] = {
            "database": str(self.dir / "db.sqlite"),
            "log_file": str(self.dir / "log.txt"),
            "workers": 2,
            "endpoints": [endpoint],
        }
        data.update(top)
        path = self.dir / "config.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return apifetch.load_config(path)

    def endpoint(self, path: str = "/plain", **extra: object) -> dict:
        ep: dict[str, object] = {
            "name": "test",
            "url": self.base + path,
            "interval_seconds": 60,
        }
        ep.update(extra)
        return ep

    def run_ep(self, endpoint: dict, **top: object) -> tuple[apifetch.RunResult, list]:
        config = self.make_config(endpoint, **top)
        store = apifetch.Store(config.database)
        try:
            result = apifetch.run_endpoint(
                config.endpoints[0], store, config.user_agent
            )
        finally:
            store.close()
        with closing(sqlite3.connect(config.database)) as conn:
            rows = conn.execute(
                "SELECT endpoint, seen_count, body FROM responses ORDER BY id"
            ).fetchall()
        return result, rows

    def test_dedupe_without_etag(self) -> None:
        endpoint = self.endpoint("/plain")
        first, _ = self.run_ep(endpoint)
        self.assertEqual((first.requests, first.new, first.duplicate), (1, 1, 0))
        second, rows = self.run_ep(endpoint)
        self.assertEqual((second.new, second.duplicate), (0, 1))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1], 2)

    def test_etag_not_modified(self) -> None:
        endpoint = self.endpoint("/ok")
        first, _ = self.run_ep(endpoint)
        self.assertEqual(first.new, 1)
        second, rows = self.run_ep(endpoint)
        self.assertTrue(second.not_modified)
        self.assertEqual(second.requests, 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(Handler.hits["/ok"], 2)

    def test_retry_then_success(self) -> None:
        endpoint = self.endpoint(
            "/flaky", max_retries=3, retry_backoff_seconds=0.05
        )
        result, _ = self.run_ep(endpoint)
        self.assertEqual(result.new, 1)
        self.assertEqual(Handler.hits["/flaky"], 3)

    def test_retry_exhausted(self) -> None:
        endpoint = self.endpoint(
            "/always500", max_retries=1, retry_backoff_seconds=0.05
        )
        with self.assertRaises(apifetch.FetchError) as ctx:
            self.run_ep(endpoint)
        self.assertEqual(ctx.exception.status, 500)
        self.assertEqual(Handler.hits["/always500"], 2)

    def test_page_pagination_stops_on_empty(self) -> None:
        endpoint = self.endpoint(
            "/pages",
            pagination={
                "type": "page",
                "param": "page",
                "start": 1,
                "max_pages": 10,
                "items_path": "items",
            },
        )
        result, rows = self.run_ep(endpoint)
        self.assertEqual(result.requests, 4)
        self.assertEqual(len(rows), 4)

    def test_page_pagination_max_pages(self) -> None:
        endpoint = self.endpoint(
            "/pages",
            pagination={
                "type": "page",
                "param": "page",
                "start": 1,
                "max_pages": 2,
            },
        )
        result, rows = self.run_ep(endpoint)
        self.assertEqual(result.requests, 2)
        self.assertEqual(len(rows), 2)

    def test_cursor_pagination(self) -> None:
        endpoint = self.endpoint(
            "/cursor",
            pagination={
                "type": "cursor",
                "param": "cursor",
                "cursor_path": "next",
                "max_pages": 10,
                "items_path": "items",
            },
        )
        result, rows = self.run_ep(endpoint)
        self.assertEqual(result.requests, 3)
        self.assertEqual(len(rows), 3)

    def test_offset_pagination(self) -> None:
        endpoint = self.endpoint(
            "/offset",
            pagination={
                "type": "offset",
                "param": "offset",
                "start": 0,
                "step": 100,
                "max_pages": 10,
                "items_path": "items",
            },
        )
        result, rows = self.run_ep(endpoint)
        self.assertEqual(result.requests, 3)
        self.assertEqual(len(rows), 3)

    def test_max_bytes_gate(self) -> None:
        endpoint = self.endpoint("/big", max_bytes=100)
        with self.assertRaises(apifetch.FetchError):
            self.run_ep(endpoint)
        with closing(sqlite3.connect(self.dir / "db.sqlite")) as conn:
            count = conn.execute("SELECT COUNT(*) FROM responses").fetchone()[0]
        self.assertEqual(count, 0)

    def test_auth_header(self) -> None:
        endpoint = self.endpoint(
            "/auth", auth={"env": "TEST_API_TOKEN", "header": "X-Token"}
        )
        with mock.patch.dict(os.environ, {"TEST_API_TOKEN": "secret"}):
            result, _ = self.run_ep(endpoint)
        self.assertEqual(result.new, 1)

    def test_post_json(self) -> None:
        endpoint = self.endpoint("/echo", method="POST", json={"a": 1})
        result, rows = self.run_ep(endpoint)
        self.assertEqual(result.new, 1)
        self.assertEqual(json.loads(rows[0][2]), {"a": 1})

    def test_config_rejects_unknown_key(self) -> None:
        with self.assertRaises(apifetch.ConfigError):
            self.make_config(self.endpoint(bogus=1))

    def test_config_rejects_bad_interval(self) -> None:
        with self.assertRaises(apifetch.ConfigError):
            self.make_config(self.endpoint(interval_seconds=0))

    def test_config_rejects_bad_pagination(self) -> None:
        with self.assertRaises(apifetch.ConfigError):
            self.make_config(
                self.endpoint(
                    pagination={"type": "cursor", "param": "cursor"}
                )
            )

    def test_relative_paths_resolve_to_config_dir(self) -> None:
        endpoint = self.endpoint("/plain")
        data = {
            "database": "data/custom.db",
            "log_file": "logs/custom.log",
            "endpoints": [endpoint],
        }
        path = self.dir / "nested" / "config.json"
        path.parent.mkdir()
        path.write_text(json.dumps(data), encoding="utf-8")
        config = apifetch.load_config(path)
        self.assertEqual(config.database, path.parent / "data" / "custom.db")
        self.assertEqual(config.log_file, path.parent / "logs" / "custom.log")


if __name__ == "__main__":
    unittest.main()
