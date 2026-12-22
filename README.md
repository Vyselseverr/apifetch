# apifetch

A single-file, **zero-dependency** (`Python 3.10+` standard library only), config-driven HTTP API poller and archiver.  
Polls each endpoint on its own schedule, automatically follows `page`, `offset`, and `cursor` pagination, retries transient errors with exponential backoff + `Retry-After`, and deduplicates response payloads by **SHA-256** into a local **SQLite** database.

---

## Quick Start

```bash
git clone https://github.com/Vyselseverr/apifetch.git
cd apifetch

python apifetch.py --validate
python apifetch.py --once
python apifetch.py
```

The included [`config.json`](config.json) targets JSONPlaceholder's public test endpoints out of the box so your first run fetches real sample data immediately. Replace or extend `endpoints` with your own APIs.

| CLI Flag | Description |
| :--- | :--- |
| `--once` | Run all selected endpoints once and exit (ideal for `cron` / Windows Task Scheduler) |
| `--endpoint <name>` | Poll only the specified endpoint(s) (repeatable) |
| `-c`, `--config <path>` | Custom path to `config.json` (defaults to `config.json` next to `apifetch.py`) |
| `--validate` | Validate `config.json` schema & required auth env vars, then exit |
| `-v`, `--verbose` | Enable debug logging |

In continuous mode (`python apifetch.py`), each endpoint runs on its own `interval_seconds` schedule with `±10%` jitter. Press `Ctrl+C` (`SIGINT` / `SIGTERM`) for a graceful shutdown that waits for in-flight requests and cleanly closes SQLite.

---

## Configuration (`config.json`)

Relative paths (`database`, `log_file`) are resolved relative to the directory containing `config.json`, so scheduled tasks work reliably regardless of the caller's working directory.

### Top-Level Options

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `database` | `string` | `data/apifetch.db` | SQLite database file path |
| `log_file` | `string` | `data/apifetch.log` | Rotating log file (`5 MB × 3` backups) |
| `workers` | `int` | `4` | Concurrent endpoint workers (`1–32`) |
| `user_agent` | `string` | `apifetch/1.0` | Default `User-Agent` header |
| `endpoints` | `array` | *required* | List of endpoint definitions (at least 1) |

### Endpoint Options

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `name` | `string` | *required* | Unique identifier (`A-Z a-z 0-9 . _ -`, max 64 chars) |
| `url` | `string` | *required* | Full `http://` or `https://` URL |
| `method` | `string` | `GET` | `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, or `HEAD` |
| `headers` | `object` | `{}` | Static HTTP headers |
| `params` | `object` | `{}` | URL query parameters (array values are repeated) |
| `json` | `any` | — | Sends JSON request body and sets `Content-Type: application/json` |
| `body` | `string` | — | Raw string request body (mutually exclusive with `json`) |
| `auth` | `object` | — | `{"env": "...", "header": "...", "prefix": "..."}` — reads secret from env var |
| `interval_seconds` | `number` | `300` | Delay between poll cycles (`1–604800`) |
| `timeout_seconds` | `number` | `20` | Socket timeout (`1–300`) |
| `max_retries` | `int` | `3` | Extra attempts after an initial transient failure (`0–10`) |
| `retry_backoff_seconds` | `number` | `2` | Exponential backoff base (`0.05–60`) |
| `max_bytes` | `int` | `10000000` | Maximum response payload size (`10 MB` default); larger payloads are rejected |
| `request_delay_seconds` | `number` | `0` | Delay between consecutive paginated page requests |
| `pagination` | `object` | — | Automatic pagination rules (see below) |

### Authentication (Secrets via Environment Variables)

Secrets are never stored in `config.json`. If the referenced environment variable is missing or empty, `apifetch` fails fast at startup with a `config error`:

```json
"auth": {
  "env": "MY_API_TOKEN",
  "header": "Authorization",
  "prefix": "Bearer "
}
```

### Pagination (`page`, `offset`, `cursor`)

| Key | Type | Description |
| :--- | :--- | :--- |
| `type` | `string` | `page`, `offset`, or `cursor` |
| `param` | `string` | Query parameter name sent for each page |
| `start` | `int` | Initial page (`1` for `page`, `0` for `offset`) |
| `step` | `int` | Step increment for `offset` (default `100`) |
| `max_pages` | `int` | Hard upper bound on pages per cycle (`1–1000`, default `10`) |
| `cursor_path` | `string` | *Required for `cursor`:* dot-notation path to next cursor in response JSON |
| `items_path` | `string` | Optional dot-notation path to items array (`""` = root array); stops when empty |

**Cursor pagination example:**

```json
"pagination": {
  "type": "cursor",
  "param": "cursor",
  "cursor_path": "meta.next_cursor",
  "max_pages": 100,
  "items_path": "data"
}
```

---

## SQLite Storage & Deduplication

Each unique payload per endpoint is stored **once** in `responses` (`UNIQUE(endpoint, sha256)`). When an endpoint returns an identical body again, `apifetch` simply updates `last_seen` and increments `seen_count` instead of bloating disk space.

```sql
-- Per-endpoint deduplication summary
SELECT endpoint, COUNT(*) AS unique_bodies, SUM(seen_count) AS total_fetches
FROM responses GROUP BY endpoint;

-- Extract JSON fields from latest snapshots
SELECT first_seen, json_extract(CAST(body AS TEXT), '$.title') AS title
FROM responses
WHERE endpoint = 'posts'
ORDER BY id DESC
LIMIT 5;
```

Columns in `responses`: `id, endpoint, url, first_seen, last_seen, seen_count, status, content_type, sha256, body`.  
Non-paginated endpoints also persist `ETag` and `Last-Modified` in `meta` to send conditional `If-None-Match` / `If-Modified-Since` headers (`HTTP 304` skips body storage completely).

---

## Reliability Guarantees

- **Transient Retries:** Retries `HTTP 408, 425, 429, 500, 502, 503, 504` and network/socket timeouts using `retry_backoff_seconds × 2^attempt` + jitter (capped at 60s), honoring server `Retry-After` headers (up to 300s).
- **Loop & Size Guards:** Stops pagination automatically if an identical page hash repeats within the same cycle or `max_pages` is reached; drops oversized responses exceeding `max_bytes`.
- **Fault Isolation:** One failing endpoint never blocks or crashes sibling endpoints.

---

## Running Tests

```bash
python -m unittest -v
```

Includes **15 offline unit tests** spinning up a local in-process HTTP test server covering SHA-256 deduplication, `ETag` / `304 Not Modified`, retry & backoff exhaustion, `page` / `offset` / `cursor` pagination chains, `max_bytes` size gates, env-var auth headers, `POST` JSON bodies, and config validation.

---

## Türkçe Özet

**apifetch**, yalnızca Python standart kütüphanesini kullanan (`Python 3.10+`, sıfır harici paket), `config.json` tabanlı zamanlanmış bir HTTP API veri toplayıcı ve arşivleyicidir. Her uç noktayı kendi periyodunda çeker, `page` / `offset` / `cursor` sayfalamasını otomatik takip eder, geçici ağ ve sunucu hatalarında (`429`, `503` vb.) üstel bekleme (`backoff` + `Retry-After`) ile yeniden dener ve gelen yanıtları **SHA-256 özetiyle tekilleştirerek** diski şişirmeden yerel **SQLite** veritabanına kaydeder.

---

## License

[MIT](LICENSE)
