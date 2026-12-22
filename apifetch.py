#!/usr/bin/env python3
"""apifetch - config-driven API poller.

Polls HTTP APIs on per-endpoint intervals, follows page/offset/cursor
pagination, retries transient failures with exponential backoff, and stores
unique response bodies in SQLite keyed by content hash.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import logging.handlers
import math
import os
import random
import re
import signal
import socket
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

LOG = logging.getLogger("apifetch")
UTC = timezone.utc

DEFAULT_USER_AGENT = "apifetch/1.0"
RETRY_STATUS = {408, 425, 429, 500, 502, 503, 504}
METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"}

TOP_KEYS = {"database", "log_file", "workers", "user_agent", "endpoints"}
ENDPOINT_KEYS = {
    "name",
    "url",
    "method",
    "headers",
    "params",
    "json",
    "body",
    "auth",
    "interval_seconds",
    "timeout_seconds",
    "max_retries",
    "retry_backoff_seconds",
    "max_bytes",
    "request_delay_seconds",
    "pagination",
}
AUTH_KEYS = {"env", "header", "prefix"}
PAGINATION_KEYS = {
    "type",
    "param",
    "start",
    "step",
    "max_pages",
    "cursor_path",
    "items_path",
}
NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")


class ConfigError(Exception):
    """Invalid or unreadable configuration."""


class FetchError(Exception):
    """A request failed after retries or is not retryable."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        retry_after: float | None = None,
        status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after
        self.status = status


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Auth:
    env: str
    header: str
    prefix: str = ""


@dataclass(frozen=True)
class Pagination:
    type: str
    param: str
    start: int = 1
    step: int = 1
    max_pages: int = 10
    cursor_path: str = ""
    items_path: str | None = None


@dataclass(frozen=True)
class Endpoint:
    name: str
    url: str
    method: str = "GET"
    headers: dict[str, str] | None = None
    params: dict[str, Any] | None = None
    body: bytes | None = None
    auth: Auth | None = None
    interval_seconds: float = 300.0
    timeout_seconds: float = 20.0
    max_retries: int = 3
    retry_backoff_seconds: float = 2.0
    max_bytes: int = 10_000_000
    request_delay_seconds: float = 0.0
    pagination: Pagination | None = None


@dataclass(frozen=True)
class Config:
    database: Path
    log_file: Path
    workers: int
    user_agent: str
    endpoints: tuple[Endpoint, ...]


def _check_keys(obj: dict[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(obj) - allowed)
    if unknown:
        raise ConfigError(f"{where}: unknown key(s): {', '.join(unknown)}")


def _string(obj: dict[str, Any], key: str, where: str) -> str:
    if key not in obj:
        raise ConfigError(f"{where}: missing '{key}'")
    value = obj[key]
    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where}.{key}: expected a non-empty string")
    return value


def _number(value: Any, where: str, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{where}: expected a number")
    if not low <= value <= high:
        raise ConfigError(f"{where}: must be between {low} and {high}")
    return float(value)


def _integer(value: Any, where: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{where}: expected an integer")
    if not low <= value <= high:
        raise ConfigError(f"{where}: must be between {low} and {high}")
    return value


def _string_map(value: Any, where: str) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ConfigError(f"{where}: expected an object")
    out: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not HEADER_NAME_RE.match(key):
            raise ConfigError(f"{where}: invalid header name {key!r}")
        if not isinstance(item, str):
            raise ConfigError(f"{where}.{key}: expected a string")
        if "\r" in item or "\n" in item:
            raise ConfigError(f"{where}.{key}: header value must not contain newlines")
        out[key] = item
    return out


def _param_scalar(value: Any, where: str) -> str | int | float | bool:
    if isinstance(value, (str, bool, int, float)):
        return value
    raise ConfigError(f"{where}: expected a string, number or boolean")


def _params(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ConfigError(f"{where}: expected an object")
    out: dict[str, Any] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not key:
            raise ConfigError(f"{where}: invalid parameter name {key!r}")
        if isinstance(item, list):
            out[key] = [_param_scalar(v, f"{where}.{key}") for v in item]
        else:
            out[key] = _param_scalar(item, f"{where}.{key}")
    return out


def _parse_auth(raw: Any, where: str) -> Auth:
    if not isinstance(raw, dict):
        raise ConfigError(f"{where}: expected an object")
    _check_keys(raw, AUTH_KEYS, where)
    env = _string(raw, "env", where)
    header = _string(raw, "header", where)
    if not HEADER_NAME_RE.match(header):
        raise ConfigError(f"{where}.header: invalid header name {header!r}")
    prefix = raw.get("prefix", "")
    if not isinstance(prefix, str):
        raise ConfigError(f"{where}.prefix: expected a string")
    if "\r" in prefix or "\n" in prefix:
        raise ConfigError(f"{where}.prefix: must not contain newlines")
    return Auth(env=env, header=header, prefix=prefix)


def _parse_pagination(raw: Any, where: str) -> Pagination:
    if not isinstance(raw, dict):
        raise ConfigError(f"{where}: expected an object")
    _check_keys(raw, PAGINATION_KEYS, where)
    ptype = _string(raw, "type", where)
    if ptype not in {"page", "offset", "cursor"}:
        raise ConfigError(f"{where}.type: expected page, offset or cursor")
    param = _string(raw, "param", where)
    max_pages = _integer(raw.get("max_pages", 10), f"{where}.max_pages", 1, 1000)
    items_path = raw.get("items_path")
    if items_path is not None and not isinstance(items_path, str):
        raise ConfigError(f"{where}.items_path: expected a string")

    if ptype == "page":
        start = _integer(raw.get("start", 1), f"{where}.start", 1, 1_000_000_000)
        return Pagination(
            type=ptype,
            param=param,
            start=start,
            max_pages=max_pages,
            items_path=items_path,
        )
    if ptype == "offset":
        start = _integer(raw.get("start", 0), f"{where}.start", 0, 1_000_000_000)
        step = _integer(raw.get("step", 100), f"{where}.step", 1, 1_000_000_000)
        return Pagination(
            type=ptype,
            param=param,
            start=start,
            step=step,
            max_pages=max_pages,
            items_path=items_path,
        )
    cursor_path = _string(raw, "cursor_path", where)
    return Pagination(
        type=ptype,
        param=param,
        max_pages=max_pages,
        cursor_path=cursor_path,
        items_path=items_path,
    )


def _parse_endpoint(raw: Any, index: int) -> Endpoint:
    where = f"endpoints[{index}]"
    if not isinstance(raw, dict):
        raise ConfigError(f"{where}: expected an object")
    _check_keys(raw, ENDPOINT_KEYS, where)

    name = _string(raw, "name", where)
    if not NAME_RE.match(name):
        raise ConfigError(f"{where}.name: use letters, digits, dot, dash or underscore")
    url = _string(raw, "url", where)
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.netloc:
        raise ConfigError(f"{where}.url: expected an absolute http(s) URL")

    method = raw.get("method", "GET")
    if not isinstance(method, str):
        raise ConfigError(f"{where}.method: expected a string")
    method = method.upper()
    if method not in METHODS:
        raise ConfigError(f"{where}.method: unsupported method {method}")

    headers = _string_map(raw.get("headers", {}), f"{where}.headers")
    params = _params(raw.get("params", {}), f"{where}.params")

    has_json = "json" in raw
    has_body = "body" in raw
    if has_json and has_body:
        raise ConfigError(f"{where}: use either 'json' or 'body', not both")
    body: bytes | None = None
    if has_json:
        body = json.dumps(raw["json"]).encode("utf-8")
        headers = {k: v for k, v in headers.items()}
        if not any(k.lower() == "content-type" for k in headers):
            headers["Content-Type"] = "application/json"
    elif has_body:
        if not isinstance(raw["body"], str):
            raise ConfigError(f"{where}.body: expected a string")
        body = raw["body"].encode("utf-8")
    if method in {"GET", "HEAD"} and body is not None:
        raise ConfigError(f"{where}: {method} requests cannot carry a body")

    auth = _parse_auth(raw["auth"], f"{where}.auth") if "auth" in raw else None
    pagination = (
        _parse_pagination(raw["pagination"], f"{where}.pagination")
        if "pagination" in raw
        else None
    )

    interval = _number(raw.get("interval_seconds", 300), f"{where}.interval_seconds", 1, 604_800)
    timeout = _number(raw.get("timeout_seconds", 20), f"{where}.timeout_seconds", 1, 300)
    retries = _integer(raw.get("max_retries", 3), f"{where}.max_retries", 0, 10)
    backoff = _number(
        raw.get("retry_backoff_seconds", 2),
        f"{where}.retry_backoff_seconds",
        0.05,
        60,
    )
    max_bytes = _integer(raw.get("max_bytes", 10_000_000), f"{where}.max_bytes", 1, 1_073_741_824)
    delay = _number(raw.get("request_delay_seconds", 0), f"{where}.request_delay_seconds", 0, 3600)

    return Endpoint(
        name=name,
        url=url,
        method=method,
        headers=headers,
        params=params,
        body=body,
        auth=auth,
        interval_seconds=interval,
        timeout_seconds=timeout,
        max_retries=retries,
        retry_backoff_seconds=backoff,
        max_bytes=max_bytes,
        request_delay_seconds=delay,
        pagination=pagination,
    )


def load_config(path: Path) -> Config:
    path = path.resolve()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc}") from None
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ConfigError(f"{path}: invalid JSON: {exc}") from None

    if not isinstance(raw, dict):
        raise ConfigError("top level: expected an object")
    _check_keys(raw, TOP_KEYS, "top level")

    base = path.parent
    database = Path(raw.get("database", "data/apifetch.db"))
    if not database.is_absolute():
        database = base / database
    log_file = Path(raw.get("log_file", "data/apifetch.log"))
    if not log_file.is_absolute():
        log_file = base / log_file

    workers = _integer(raw.get("workers", 4), "workers", 1, 32)
    user_agent = raw.get("user_agent", DEFAULT_USER_AGENT)
    if not isinstance(user_agent, str) or not user_agent:
        raise ConfigError("user_agent: expected a non-empty string")

    raw_endpoints = raw.get("endpoints")
    if not isinstance(raw_endpoints, list) or not raw_endpoints:
        raise ConfigError("endpoints: expected a non-empty array")
    endpoints = tuple(_parse_endpoint(item, i) for i, item in enumerate(raw_endpoints))
    names = [ep.name for ep in endpoints]
    if len(names) != len(set(names)):
        raise ConfigError("endpoints: duplicate name")

    return Config(
        database=database,
        log_file=log_file,
        workers=workers,
        user_agent=user_agent,
        endpoints=endpoints,
    )


def check_environment(endpoints: tuple[Endpoint, ...]) -> None:
    missing = sorted(
        {ep.auth.env for ep in endpoints if ep.auth and not os.environ.get(ep.auth.env)}
    )
    if missing:
        raise ConfigError("missing environment variable(s): " + ", ".join(missing))


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Page:
    url: str
    status: int
    body: bytes
    content_type: str = ""
    etag: str | None = None
    last_modified: str | None = None
    not_modified: bool = False


@dataclass
class RunResult:
    endpoint: str
    requests: int = 0
    pages: int = 0
    new: int = 0
    duplicate: int = 0
    bytes: int = 0
    not_modified: bool = False


def _set_header(headers: dict[str, str], name: str, value: str) -> None:
    for key in [k for k in headers if k.lower() == name.lower()]:
        del headers[key]
    headers[name] = value


def _param_text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def encode_params(params: dict[str, Any]) -> str:
    pairs: list[tuple[str, str]] = []
    for key, value in params.items():
        values = value if isinstance(value, list) else [value]
        for item in values:
            pairs.append((key, _param_text(item)))
    return urllib.parse.urlencode(pairs)


def build_url(base: str, params: dict[str, Any]) -> str:
    parts = urllib.parse.urlsplit(base)
    query = [
        (k, v)
        for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        if k not in params
    ]
    if params:
        query.extend(urllib.parse.parse_qsl(encode_params(params), keep_blank_values=True))
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(query), parts.fragment)
    )


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0.0, (when - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return None


def _decode_body(raw: bytes, encoding: str, limit: int) -> bytes:
    encoding = encoding.strip().lower()
    if not encoding or encoding == "identity":
        data = raw
    elif encoding == "gzip":
        data = gzip.decompress(raw)
    elif encoding == "deflate":
        try:
            data = zlib.decompress(raw)
        except zlib.error:
            data = zlib.decompress(raw, -zlib.MAX_WBITS)
    else:
        raise FetchError(f"unsupported Content-Encoding: {encoding}", retryable=False)
    if len(data) > limit:
        raise FetchError(
            f"response body exceeds max_bytes ({limit})", retryable=False
        )
    return data


def _request_headers(
    ep: Endpoint, user_agent: str, extra: dict[str, str]
) -> dict[str, str]:
    headers: dict[str, str] = {"User-Agent": user_agent, "Accept": "*/*"}
    for key, value in (ep.headers or {}).items():
        _set_header(headers, key, value)
    if ep.auth:
        token = os.environ.get(ep.auth.env)
        if not token:
            raise FetchError(
                f"environment variable {ep.auth.env} is not set", retryable=False
            )
        value = ep.auth.prefix + token
        if "\r" in value or "\n" in value:
            raise FetchError(
                f"auth value for {ep.auth.env} contains a newline", retryable=False
            )
        _set_header(headers, ep.auth.header, value)
    for key, value in extra.items():
        _set_header(headers, key, value)
    return headers


def fetch_once(ep: Endpoint, url: str, headers: dict[str, str]) -> Page:
    request = urllib.request.Request(
        url, data=ep.body, headers=headers, method=ep.method
    )
    try:
        with urllib.request.urlopen(request, timeout=ep.timeout_seconds) as response:
            raw = response.read(ep.max_bytes + 1)
            if len(raw) > ep.max_bytes:
                raise FetchError(
                    f"response body exceeds max_bytes ({ep.max_bytes})",
                    retryable=False,
                )
            body = _decode_body(
                raw, response.headers.get("Content-Encoding", ""), ep.max_bytes
            )
            return Page(
                url=url,
                status=response.status,
                body=body,
                content_type=response.headers.get("Content-Type", ""),
                etag=response.headers.get("ETag"),
                last_modified=response.headers.get("Last-Modified"),
            )
    except urllib.error.HTTPError as exc:
        if exc.code == 304:
            return Page(
                url=url,
                status=304,
                body=b"",
                etag=exc.headers.get("ETag"),
                last_modified=exc.headers.get("Last-Modified"),
                not_modified=True,
            )
        detail = ""
        try:
            detail = exc.read(512).decode("utf-8", "replace").strip()
        except OSError:
            pass
        message = f"HTTP {exc.code}"
        if detail:
            message += f": {detail[:200]}"
        raise FetchError(
            message,
            retryable=exc.code in RETRY_STATUS,
            retry_after=_parse_retry_after(exc.headers.get("Retry-After")),
            status=exc.code,
        ) from None
    except FetchError:
        raise
    except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        raise FetchError(f"network error: {reason}", retryable=True) from None


def _backoff(ep: Endpoint, attempt: int) -> float:
    base = ep.retry_backoff_seconds
    return min(60.0, base * (2**attempt) + random.uniform(0, base))


def fetch_page(ep: Endpoint, url: str, extra_headers: dict[str, str], user_agent: str) -> Page:
    attempt = 0
    while True:
        headers = _request_headers(ep, user_agent, extra_headers)
        try:
            return fetch_once(ep, url, headers)
        except FetchError as exc:
            if not exc.retryable or attempt >= ep.max_retries:
                raise
            delay = exc.retry_after if exc.retry_after is not None else _backoff(ep, attempt)
            delay = min(delay, 300.0)
            attempt += 1
            LOG.warning(
                "[%s] %s - retry %d/%d in %.2fs",
                ep.name,
                exc,
                attempt,
                ep.max_retries,
                delay,
            )
            time.sleep(delay)


# --------------------------------------------------------------------------
# Storage
# --------------------------------------------------------------------------


def utc_now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def http_meta_key(url: str) -> str:
    return "http:" + hashlib.sha256(url.encode("utf-8")).hexdigest()


class Store:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = sqlite3.connect(
            path, check_same_thread=False, timeout=30
        )
        conn = self._conn
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS responses (
                id INTEGER PRIMARY KEY,
                endpoint TEXT NOT NULL,
                url TEXT NOT NULL,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                seen_count INTEGER NOT NULL DEFAULT 1,
                status INTEGER NOT NULL,
                content_type TEXT NOT NULL DEFAULT '',
                sha256 TEXT NOT NULL,
                body BLOB NOT NULL,
                UNIQUE(endpoint, sha256)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_responses_endpoint_seen "
            "ON responses(endpoint, last_seen)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.commit()

    def save(
        self,
        endpoint: str,
        url: str,
        status: int,
        content_type: str,
        digest: str,
        body: bytes,
    ) -> bool:
        """Store the body if new. Returns True on insert, False on duplicate."""
        now = utc_now()
        with self._lock:
            conn = self._require()
            with conn:
                row = conn.execute(
                    "SELECT id FROM responses WHERE endpoint = ? AND sha256 = ?",
                    (endpoint, digest),
                ).fetchone()
                if row:
                    conn.execute(
                        "UPDATE responses SET last_seen = ?, seen_count = seen_count + 1 "
                        "WHERE id = ?",
                        (now, row[0]),
                    )
                    return False
                conn.execute(
                    "INSERT INTO responses "
                    "(endpoint, url, first_seen, last_seen, seen_count, status, "
                    "content_type, sha256, body) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)",
                    (endpoint, url, now, now, status, content_type, digest, body),
                )
                return True

    def get_meta(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._require().execute(
                "SELECT value FROM meta WHERE key = ?", (key,)
            ).fetchone()
        if not row:
            return None
        try:
            value = json.loads(row[0])
        except json.JSONDecodeError:
            LOG.warning("ignoring corrupt meta row %s", key)
            return None
        return value if isinstance(value, dict) else None

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            conn = self._require()
            with conn:
                conn.execute(
                    "INSERT INTO meta (key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (key, value),
                )

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _require(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("store is closed")
        return self._conn


# --------------------------------------------------------------------------
# Polling
# --------------------------------------------------------------------------


def get_path(document: Any, path: str) -> Any:
    if path == "":
        return document
    current = document
    for part in path.split("."):
        if isinstance(current, list):
            try:
                current = current[int(part)]
            except (ValueError, IndexError):
                return None
        elif isinstance(current, dict):
            current = current.get(part)
        else:
            return None
    return current


def _json_body(page: Page, ep: Endpoint) -> Any:
    try:
        return json.loads(page.body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise FetchError(
            f"response is not valid JSON: {exc}", retryable=False
        ) from None


def run_endpoint(ep: Endpoint, store: Store, user_agent: str) -> RunResult:
    pag = ep.pagination
    max_pages = pag.max_pages if pag else 1
    page_index = 0
    cursor: Any = None
    seen: set[str] = set()
    result = RunResult(endpoint=ep.name)

    while page_index < max_pages:
        params = dict(ep.params or {})
        if pag:
            if pag.type == "page":
                params[pag.param] = pag.start + page_index
            elif pag.type == "offset":
                params[pag.param] = pag.start + page_index * pag.step
            elif pag.type == "cursor" and cursor is not None:
                params[pag.param] = cursor

        url = build_url(ep.url, params)
        conditional: dict[str, str] = {}
        meta_key = http_meta_key(url)
        if pag is None:
            meta = store.get_meta(meta_key)
            if meta:
                if meta.get("etag"):
                    conditional["If-None-Match"] = str(meta["etag"])
                if meta.get("last_modified"):
                    conditional["If-Modified-Since"] = str(meta["last_modified"])

        page = fetch_page(ep, url, conditional, user_agent)
        result.requests += 1

        if page.not_modified:
            result.not_modified = True
            LOG.info("[%s] 304 not modified: %s", ep.name, url)
            break

        digest = hashlib.sha256(page.body).hexdigest()
        if digest in seen:
            LOG.info("[%s] identical page body repeated, stopping pagination", ep.name)
            break
        seen.add(digest)

        is_new = store.save(
            ep.name, url, page.status, page.content_type, digest, page.body
        )
        result.pages += 1
        result.new += int(is_new)
        result.duplicate += int(not is_new)
        result.bytes += len(page.body)
        LOG.info(
            "[%s] %d %s %d bytes %s",
            ep.name,
            page.status,
            url,
            len(page.body),
            "new" if is_new else "duplicate",
        )

        if pag is None and (page.etag or page.last_modified):
            store.set_meta(
                meta_key,
                json.dumps({"etag": page.etag, "last_modified": page.last_modified}),
            )

        if pag and pag.type == "cursor":
            cursor = get_path(_json_body(page, ep), pag.cursor_path)
            if cursor is None or cursor == "":
                break

        if pag and pag.items_path is not None:
            items = get_path(_json_body(page, ep), pag.items_path)
            if isinstance(items, list) and not items:
                LOG.info("[%s] empty page, stopping pagination", ep.name)
                break

        page_index += 1
        if pag and ep.request_delay_seconds > 0 and page_index < max_pages:
            time.sleep(ep.request_delay_seconds)

    LOG.info(
        "[%s] done: %d request(s), %d new, %d duplicate, %d bytes",
        ep.name,
        result.requests,
        result.new,
        result.duplicate,
        result.bytes,
    )
    return result


def _guarded_run(ep: Endpoint, store: Store, user_agent: str) -> bool:
    try:
        run_endpoint(ep, store, user_agent)
        return True
    except FetchError as exc:
        LOG.error("[%s] %s", ep.name, exc)
    except Exception:
        LOG.exception("[%s] unexpected error", ep.name)
    return False


# --------------------------------------------------------------------------
# Scheduling and CLI
# --------------------------------------------------------------------------


def setup_logging(path: Path, verbose: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    # pythonw.exe has no stderr; file logging must stand alone.
    if sys.stderr is not None:
        console = logging.StreamHandler()
        console.setFormatter(fmt)
        root.addHandler(console)
    file_handler = logging.handlers.RotatingFileHandler(
        path, maxBytes=5_000_000, backupCount=3, encoding="utf-8"
    )
    file_handler.setFormatter(fmt)
    root.addHandler(file_handler)


def run_service(config: Config) -> None:
    store = Store(config.database)
    endpoints = config.endpoints
    by_name = {ep.name: ep for ep in endpoints}
    stop = threading.Event()

    def handle_signal(signum: int, _frame: Any) -> None:
        LOG.info("signal %s received, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_signal)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, handle_signal)

    next_run = {ep.name: time.monotonic() for ep in endpoints}
    running: dict[str, Future[bool]] = {}
    pool = ThreadPoolExecutor(max_workers=config.workers, thread_name_prefix="fetch")

    LOG.info(
        "service started: %d endpoint(s), %d worker(s), db=%s",
        len(endpoints),
        config.workers,
        config.database,
    )
    try:
        while not stop.is_set():
            now = time.monotonic()
            for ep in endpoints:
                if ep.name in running or next_run[ep.name] > now:
                    continue
                running[ep.name] = pool.submit(
                    _guarded_run, ep, store, config.user_agent
                )
                next_run[ep.name] = math.inf

            for name, future in list(running.items()):
                if not future.done():
                    continue
                del running[name]
                if not future.result():
                    LOG.error("[%s] run failed", name)
                delay = max(
                    1.0, by_name[name].interval_seconds * random.uniform(0.9, 1.1)
                )
                next_run[name] = time.monotonic() + delay

            wait = min(next_run.values()) - time.monotonic()
            stop.wait(min(max(wait, 0.05), 1.0))
    finally:
        LOG.info("draining %d in-flight run(s)", len(running))
        pool.shutdown(wait=True)
        store.close()
        LOG.info("service stopped")


def run_once(config: Config, selected: set[str]) -> int:
    store = Store(config.database)
    failures = 0
    try:
        for ep in config.endpoints:
            if selected and ep.name not in selected:
                continue
            try:
                result = run_endpoint(ep, store, config.user_agent)
                print(
                    f"{ep.name}: ok  requests={result.requests} new={result.new} "
                    f"duplicate={result.duplicate} bytes={result.bytes}"
                )
            except FetchError as exc:
                failures += 1
                print(f"{ep.name}: FAILED  {exc}", file=sys.stderr)
            except Exception as exc:
                failures += 1
                LOG.exception("[%s] unexpected error", ep.name)
                print(f"{ep.name}: FAILED  unexpected error: {exc}", file=sys.stderr)
    finally:
        store.close()
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Poll HTTP APIs on a schedule and store unique responses in SQLite."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).with_name("config.json"),
        help="config file (default: config.json next to this script)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="run every selected endpoint once and exit",
    )
    parser.add_argument(
        "--endpoint",
        action="append",
        default=[],
        metavar="NAME",
        help="limit to this endpoint (repeatable)",
    )
    parser.add_argument(
        "--validate", action="store_true", help="validate config and exit"
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        check_environment(config.endpoints)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    try:
        setup_logging(config.log_file, args.verbose)
    except OSError as exc:
        print(f"cannot open log file: {exc}", file=sys.stderr)
        return 2

    if args.validate:
        print(f"config OK: {len(config.endpoints)} endpoint(s)")
        return 0

    if args.endpoint:
        known = {ep.name for ep in config.endpoints}
        missing = [name for name in args.endpoint if name not in known]
        if missing:
            print(f"unknown endpoint(s): {', '.join(missing)}", file=sys.stderr)
            return 2

    try:
        if args.once:
            return run_once(config, set(args.endpoint))
        run_service(config)
    except (OSError, sqlite3.Error) as exc:
        print(f"storage error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
