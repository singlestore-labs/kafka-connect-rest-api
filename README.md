# REST API Source Connector for SingleStore

**Attention**: The code in this repository is intended for experimental use only and is not fully tested, documented, or
supported by SingleStore. Visit the [SingleStore Forums](https://www.singlestore.com/forum/) to ask questions about this
repository.

A Kafka Connect source connector that reads records from a REST API and loads them into SingleStore through a [connector pipeline](https://docs.singlestore.com/db/v10/load-data/data-sources/create-a-custom-connector-pipeline/). Each record in the response becomes one row.

**Connector class:** `com.singlestore.kafka.connect.rest.RestSourceConnector`
**Short name:** `RestSourceConnector`

It covers the HTTP side of the `ApiIngestor` Airflow operator: GET and POST requests, bearer / SSWS / raw header / basic / query-string API key authentication, link header, next URL, cursor, page and offset pagination, JSON and CSV responses, and time-window placeholders in place of Airflow's date templating. See [Moving from the Airflow operator](#moving-from-the-airflow-operator).

## How it works

- A **fetch** reads all of the endpoint's data, page by page. For each page the connector sends the request, finds the records, and works out the request for the next page.
- Each page with records is one SingleStore batch. Every record in the batch stores that next page as its offset, and the batch and its offset are committed together, so after a failure the pipeline resumes from the page that failed.
- Empty pages in the middle of a fetch are skipped. The next page is not requested until the following poll, which is also what marks the fetch finished when nothing is left.
- Records come from a JSON response (`rest.records.path`) or a CSV response (one object per row, keyed by the header row).
- Each record is emitted as its JSON text (UTF-8 bytes). Text is kept as sent, and numbers stay numerically exact: large integers and decimals are never rounded to floating point (`0.0000001` may be written as `1E-7`).
- A JSON body must be a single JSON value. Anything after it, such as NDJSON lines or trailing text, fails the fetch instead of being silently dropped.
- `rest.fetch.mode` decides what happens after a fetch:
  - `once` (default): fetch one time, then stay idle. `START PIPELINE ... FOREGROUND` loads every page and returns.
  - `repeat`: fetch again `rest.repeat.interval.ms` after the previous fetch finished. Use a primary key and `REPLACE` so the table holds the latest copy, or the time window placeholders to fetch only what changed.
- The connector always runs **one task** per pipeline, whatever `tasks.max` says. One endpoint is one stream.

## Requirements

- SingleStore with connector pipelines (a Preview feature). Tested on SingleStore **10.10.0**.
- Java 25 on every SingleStore host (a SingleStore requirement). The jar itself runs on Java 17 or newer.
- Network access from the SingleStore leaf nodes to the API.
- **Helios:** SingleStore's Helios documentation says custom connectors are not supported there and to contact SingleStore Support for a connector that is not on the supported list. Agree the deployment with SingleStore Support before relying on it.

## Build

With JDK 17+ and Maven 3.9+:

```bash
mvn clean package
```

Or with Docker only:

```bash
docker run --rm -v "$PWD":/work -w /work -v "$PWD/.m2":/root/.m2 maven:3.9-eclipse-temurin-25 mvn -B clean package
```

The output is `target/kafka-connect-rest-<version>.jar`. It is an uber-jar: it bundles Jackson relocated under `com.singlestore.kafka.connect.rest.shaded`, so it cannot clash with the Jackson already on the extractor classpath. Kafka Connect and SLF4J are provided by SingleStore and are not bundled.

## Deploy

**Self-managed:**

1. Copy the jar to `<singlestore-install-dir>/extractors/lib-extractor-connect/` on **every** aggregator and leaf node, readable by the SingleStore user. Remove any older version of this jar from that directory: all jars there share one classpath.
2. Enable connector pipelines (needs `SUPER`):
   ```sql
   SET GLOBAL experimental_features_config = 'connector_pipelines_enabled=true';
   ```

To replace the jar later: stop the pipelines that use it, replace the file, start them again. No restart is needed.

**Helios:** give the jar to SingleStore Support (see Requirements).

## Configuration

All settings go in the pipeline's `CONFIG` JSON, except secrets, which go in `CREDENTIALS`. `SHOW CREATE PIPELINE` and `information_schema.PIPELINES` show `CONFIG` to anyone who can see the pipeline, but show `CREDENTIALS` as `<CREDENTIALS REDACTED>` to users without `SUPER`. Users with `SUPER`, such as `root`, see `CREDENTIALS` in clear text (verified on 10.10.0). The connector reads both the same way. Write every value as a JSON string (`"2"`, `"true"`); SingleStore rejects nested JSON objects in `CONFIG`.

### Request

| Name | Description | Default |
|------|-------------|---------|
| `rest.url` | Full `http://` or `https://` URL, including the query string. May contain `{window_start}` and `{window_end}`. | (required) |
| `rest.method` | `GET` or `POST`. | `GET` |
| `rest.body` | JSON request body for `POST`, written as a string (see [POST bodies](#post-bodies)). May contain the window placeholders. | none |
| `rest.header.<Name>` | A request header, for example `"rest.header.Accept": "application/vnd.github+json"`. Repeat for more headers. Put secret headers in `CREDENTIALS`. | |
| `rest.connect.timeout.ms` | Maximum time to open the connection. | `10000` |
| `rest.request.timeout.ms` | Maximum time for one request, until the whole body is read. | `90000` |

Every request sends `User-Agent: singlestore-kafka-connect-rest/<version>` and `Accept: application/json` (`*/*` for CSV), unless you set those headers. A request with a body sends `Content-Type: application/json` unless you set it. Redirects are followed, except from https to http. Like most HTTP clients, including Python `requests`, the JDK drops the `Authorization` header when a redirect goes to another host; other headers, including a `raw_header` with a custom name, are sent along.

### Authentication

| Name | Description | Default |
|------|-------------|---------|
| `rest.auth.type` | `none`, `bearer`, `ssws`, `raw_header`, `basic` or `query_param` (see below). | `none` |
| `rest.auth.token` | Token for `bearer`, `ssws`, `raw_header` and `query_param`. Put it in `CREDENTIALS`. | |
| `rest.auth.username` | User name for `basic`. | |
| `rest.auth.password` | Password for `basic`. Put it in `CREDENTIALS`. | empty |
| `rest.auth.header.name` | Header name for `raw_header`. | `Authorization` |
| `rest.auth.query.param` | Query parameter name for `query_param`. | |

| `rest.auth.type` | Sends |
|------|-------|
| `bearer` | `Authorization: Bearer <token>` |
| `ssws` | `Authorization: SSWS <token>` (Okta) |
| `raw_header` | `<rest.auth.header.name>: <token>`, the token as is |
| `basic` | `Authorization: Basic base64(<username>:<password>)`. For APIs that take an API key as the user name (Cursor), set the key as `rest.auth.username` and leave the password out. |
| `query_param` | `?<rest.auth.query.param>=<token>`, added to every request. Leave it out of `rest.url`. It is never written to offsets, and it is removed from next-page links before they are stored. |

`rest.auth.token`, `rest.auth.username` and `rest.auth.password` (also in their URL-encoded form) are replaced by `[hidden]` in error messages, in case the API echoes them back. `rest.header.*` values are not. Header values, including credentials, are checked when the pipeline is created, so a token containing a line break or another control character fails `CREATE PIPELINE`.

### Response

| Name | Description | Default |
|------|-------------|---------|
| `rest.response.format` | `json` or `csv`. | `json` |
| `rest.records.path` | JSON: dotted path to the records, for example `data` or `result.items`. Empty means the response root. An array gives one record per element, an object gives one record, a missing or `null` value gives no records. | `""` |
| `rest.csv.delimiter` | CSV: one character, or `tab`. | `,` |
| `rest.csv.quote` | CSV: quote character. | `"` |
| `rest.csv.filter.printable` | CSV: drop every character that is not printable ASCII or whitespace before parsing (like the operator's `filter_printable`; this also drops letters such as é). | `false` |

CSV values are strings; SingleStore converts them to the column types on load. A row with fewer values than the header gets nulls for the rest; a row with more values fails the fetch.

### Pagination

| Name | Description | Default |
|------|-------------|---------|
| `rest.pagination.type` | `none`, `link_header`, `next_url`, `cursor`, `page` or `offset`. | `none` |
| `rest.pagination.next.url.path` | `next_url`: dotted path to the next page's URL in the response. Absolute or relative URLs both work. | |
| `rest.pagination.cursor.path` | `cursor`: dotted path to the cursor in the response. | |
| `rest.pagination.param` | `cursor`, `page`, `offset`: query parameter or body field that carries the cursor, page number or offset. | `page` / `offset`; required for `cursor` |
| `rest.pagination.target` | `cursor`, `page`, `offset`: `params` (query string) or `body` (top-level field of the JSON body; needs `POST`). | `params` |
| `rest.pagination.page.size` | `page`, `offset`: records per page. `offset` steps by it. Both stop after a page with fewer records, unless `has.more.path` is set. | |
| `rest.pagination.has.more.path` | `next_url`, `cursor`, `page`, `offset`: dotted path to a boolean in the response. Pagination stops when it is false or missing. For `page` and `offset`, it replaces the short-page check. | |

| Type | Next page | Stops when |
|------|-----------|-----------|
| `link_header` | URL in the `Link: <url>; rel="next"` header (GitHub REST, Okta) | no `rel="next"` link |
| `next_url` | URL at `next.url.path` in the body (CaptivateIQ) | the URL is missing, null or empty, or has-more is false |
| `cursor` | cursor at `cursor.path`, sent as `param` (IncidentIO, ChartHop, Zendesk) | the cursor is missing, null or empty, or has-more is false |
| `page` | page number + 1. Put the first page in `rest.url` (`&page=1`) or the body. | a page has fewer than `page.size` records, or has-more is false |
| `offset` | offset + `page.size`. Put the first offset in `rest.url` (`&offset=0`) or the body. | a page has fewer than `page.size` records, or has-more is false |

- A page with no records but more pages after it does not end the fetch: the connector reads on to the next page with records in the same batch.
- If the next page request is identical to the current one, the fetch fails instead of looping forever.
- Relative next-page URLs, including query-only ones such as `?page=2`, are resolved against the current request URL (RFC 3986).

### Schedule and time window

| Name | Description | Default |
|------|-------------|---------|
| `rest.fetch.mode` | `once` or `repeat`. | `once` |
| `rest.repeat.interval.ms` | With `repeat`: wait between the end of one fetch and the start of the next. 1000 to 31536000000 (365 days). | `3600000` (1 h) |
| `rest.poll.timeout.ms` | Maximum time one `poll()` spends skipping empty pages before returning. | `60000` (1 min) |
| `rest.window.start.initial` | Value of `{window_start}` for the first fetch: an ISO-8601 time (`2026-01-01T00:00:00Z`) or a duration before the first fetch (`P7D`, `PT6H`). Required when `{window_start}` is used. | |
| `rest.window.format` | How the placeholders are written: `iso` (`2026-01-01T00:00:00Z`), `epoch_seconds`, `epoch_millis`, or a pattern such as `yyyy-MM-dd` (UTC). | `iso` |
| `kafka.topic` | Topic name set on each record. SingleStore only uses it as a label. | `rest-api` |

**Time window placeholders** replace Airflow's `{{ data_interval_start }}` / `{{ data_interval_end }}`:

- `{window_end}` is the time the fetch started, in whole seconds.
- `{window_start}` is the previous finished fetch's `{window_end}`, or `rest.window.start.initial` for the first fetch.
- So in `repeat` mode each fetch asks only for what changed since the previous fetch started, with no gaps. The windows meet exactly, so a record stamped on the boundary may be fetched twice; use a primary key with `REPLACE`.
- The window is stored in the offsets, so it carries on correctly after a restart.
- In `rest.url` the values are URL-encoded. In `rest.body` they are inserted as text: quote them for `iso` and patterns (`"{window_start}"`); epoch formats can go unquoted.
- An unknown `{name}` in `rest.url` fails `CREATE PIPELINE`. In `rest.body` other braces are allowed, so a misspelled placeholder there is sent as written.

SingleStore framework options such as `output.value.field`, `output.value.merge`, `output.timestamp` and `tasks.max` can go in the same `CONFIG`; the connector ignores them.

All settings are checked when the pipeline is created, so a bad combination fails `CREATE PIPELINE` with a message naming the setting. For example, `page` pagination without the first page in the URL fails with *"Add the first page to the query string, for example page=1"*.

### POST bodies

`rest.body` is JSON inside the `CONFIG` JSON inside a SQL string, so each quote in the body is written `\\"`:

```sql
CONFIG '{
  "rest.url": "https://api.example.com/v1/events",
  "rest.method": "POST",
  "rest.body": "{\\"page\\": 1, \\"pageSize\\": 100, \\"startDate\\": {window_start}}",
  ...
}'
```

SQL turns `\\"` into `\"`, and JSON turns `\"` into `"`, so the connector receives `{"page": 1, "pageSize": 100, "startDate": ...}`.

## Examples

### Quick look: let SingleStore create the table

`"output.value.field": ""` turns each record's fields into typed columns.

```sql
CREATE INFERRED PIPELINE users AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "https://jsonplaceholder.typicode.com/users", "output.value.field": ""}'
CREDENTIALS '{}'
FORMAT JSON;

START PIPELINE users FOREGROUND;
SELECT id, name, email FROM users;
```

`CREATE INFERRED PIPELINE` reads one batch (the first page with records) to infer the schema and discards it, so that page is requested again when the pipeline runs. Inference guesses types from that sample; for example an integer too large for `BIGINT` becomes `DOUBLE` and loses precision. Use an explicit table for production.

### Production: GitHub REST with a bearer token and Link header paging

```sql
CREATE TABLE repos (
  id         BIGINT NOT NULL,
  full_name  VARCHAR(500),
  updated_at DATETIME,
  fetched_at DATETIME(6),
  PRIMARY KEY (id)
);

CREATE PIPELINE repos AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{
  "rest.url": "https://api.github.com/orgs/my-org/repos?per_page=100",
  "rest.header.Accept": "application/vnd.github+json",
  "rest.header.X-GitHub-Api-Version": "2022-11-28",
  "rest.auth.type": "bearer",
  "rest.pagination.type": "link_header",
  "output.value.merge": "",
  "output.value": "true",
  "output.timestamp": "true",
  "output.topic": "false"
}'
CREDENTIALS '{"rest.auth.token": "<github token>"}'
REPLACE INTO TABLE repos
FORMAT JSON
(id <- value::id, full_name <- value::full_name, @updated <- value::updated_at, @fetched_ms <- timestamp)
SET updated_at = STR_TO_DATE(@updated, '%Y-%m-%dT%H:%i:%sZ'),
    fetched_at = FROM_UNIXTIME(@fetched_ms / 1000);

START PIPELINE repos FOREGROUND;
```

- `output.value.merge` exposes the record as `value` next to `timestamp`, which is the fetch time in epoch milliseconds.
- For simple column mappings without metadata, use `"output.value.field": ""` and map fields directly: `(id <- id, full_name <- full_name)`.
- SingleStore requires a duplicate-key policy (`REPLACE`, `SKIP DUPLICATE KEY ERRORS` or `ON DUPLICATE KEY UPDATE`) when the table has a unique key.

### Incremental refresh every 15 minutes with a time window

```sql
CREATE PIPELINE incidents AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{
  "rest.url": "https://api.example.com/v2/incidents?updated_after={window_start}&page_size=100",
  "rest.records.path": "incidents",
  "rest.pagination.type": "cursor",
  "rest.pagination.cursor.path": "pagination_meta.after",
  "rest.pagination.param": "after",
  "rest.auth.type": "bearer",
  "rest.fetch.mode": "repeat",
  "rest.repeat.interval.ms": "900000",
  "rest.window.start.initial": "P30D",
  "output.value.field": ""
}'
CREDENTIALS '{"rest.auth.token": "<token>"}'
REPLACE INTO TABLE incidents FORMAT JSON (id <- id, name <- name, status <- status);

START PIPELINE incidents;
```

The first fetch reads the last 30 days; every later fetch reads only what changed since the previous one started.

### CSV report

```sql
CREATE PIPELINE pigment_export AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{
  "rest.url": "https://pigment.example.com/api/export/view/123",
  "rest.method": "POST",
  "rest.auth.type": "bearer",
  "rest.response.format": "csv",
  "rest.csv.delimiter": ";",
  "rest.csv.filter.printable": "true",
  "output.value.field": ""
}'
CREDENTIALS '{"rest.auth.token": "<token>"}'
REPLACE INTO TABLE pigment_rows FORMAT JSON (id <- `Id`, amount <- `Amount`);
```

### Inspect the raw records

```sql
CREATE TABLE raw_records (data JSON NOT NULL);

CREATE PIPELINE raw_records AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "https://jsonplaceholder.typicode.com/users",
  "output.key": "true", "output.value": "true", "output.timestamp": "true", "output.headers": "true",
  "output.topic": "true", "output.source.partition": "true", "output.source.offset": "true"}'
CREDENTIALS '{}'
INTO TABLE raw_records FORMAT JSON (data <- %);

START PIPELINE raw_records FOREGROUND;
```

Without an output mode, `value` holds the record base64-encoded, as SingleStore documents for byte payloads.

## Moving from the Airflow operator

| Operator config | Connector setting |
|-----------------|-------------------|
| connection host + `endpoint`, or `url` | `rest.url` (full URL) |
| `method`, `request_body` | `rest.method`, `rest.body` |
| `request_params` | query string in `rest.url` |
| `request_headers` | `rest.header.<Name>` |
| `timeout: [connect, read]` | `rest.connect.timeout.ms`, `rest.request.timeout.ms` |
| `auth.type: bearer` / `ssws` | `rest.auth.type: bearer` / `ssws`, token in `CREDENTIALS` |
| `auth.type: raw_header`, `header_name` | `rest.auth.type: raw_header`, `rest.auth.header.name` |
| `auth.type: basic` (incl. `use_password_as_user`) | `rest.auth.type: basic`; the API key as `rest.auth.username` |
| `paginator.type: link_header` | `rest.pagination.type: link_header` |
| `paginator.type: next_url`, `url_path`, `has_more` | `next_url`, `rest.pagination.next.url.path`, `rest.pagination.has.more.path`. Relative URLs are resolved against the request URL, so `base_url` is not needed. |
| `paginator.type: cursor`, `cursor_path`, `cursor_param`, `cursor_target`, `has_more` | `cursor`, `rest.pagination.cursor.path`, `rest.pagination.param`, `rest.pagination.target`, `rest.pagination.has.more.path` |
| `paginator.type: page_per_page`, `per_page`, `page_param`, `target`, `has_next_path` | `page`, `rest.pagination.page.size`, `rest.pagination.param`, `rest.pagination.target`, `rest.pagination.has.more.path`. Put the start page in the URL or body instead of `start_page`. |
| `paginator.type: offset`, `limit`, `offset_param` | `offset`, `rest.pagination.page.size`, `rest.pagination.param`. Put the start offset in the URL instead of `start_offset`. |
| `extractor.type: root_list` / `node_path` / `single_row` | `rest.records.path` (empty for the root) |
| `extractor.type: csv_body`, `delimiter`, `quotechar`, `filter_printable` | `rest.response.format: csv`, `rest.csv.delimiter`, `rest.csv.quote`, `rest.csv.filter.printable` |
| Jinja dates such as `{{ data_interval_start }}` | `{window_start}` / `{window_end}` |
| `sink` (`load_clause`, `set_clause`) | the pipeline's `INTO TABLE ... (col <- field) SET ...` |
| Airflow schedule | `rest.fetch.mode: repeat` with `rest.repeat.interval.ms`, or an external `START PIPELINE ... FOREGROUND` |

Not covered: GraphQL pagination, OAuth2, response validators (`body_error`, GitHub rate-limit detection), retry policies and the client-side rate limit, `ReportDownloadSource`, and `require_keys` / `wrap_single` on the extractors.

## Operations

### Running a `once` pipeline again

A finished `once` pipeline stays idle, even across `START PIPELINE`, because its stored offset says the fetch finished. On SingleStore 10.10.0:

- `ALTER PIPELINE ... SET OFFSETS` (`EARLIEST`, `LATEST` or JSON) is rejected for connector pipelines with *"Feature 'Offset-modifying ALTER PIPELINE with CDC pipelines' is not supported"*, although the SingleStore docs list it.
- `CREATE OR REPLACE PIPELINE` keeps the stored offsets, so it does not fetch again.
- **Changing `rest.url`** with `ALTER PIPELINE ... SET CONFIG` and then `START PIPELINE ... FOREGROUND` fetches the new URL. The URL is the source partition, so a new URL (for example a new date range in the query string) starts with no stored offset. `SET CONFIG` replaces the whole `CONFIG`, so repeat every setting.
- **`DROP PIPELINE` then `CREATE PIPELINE`** clears the offsets and the next start fetches again. In one of three tests, a pipeline re-created under the same name loaded nothing on its first start, and fetched normally when started again later. Check that a batch succeeded (see below) when you rely on this.

Changing settings other than `rest.url` keeps the stored position: an unfinished fetch resumes with its stored next-page request. For a regular refresh, `repeat` mode avoids all of this.

### Offsets

The source partition is `{"url": "<rest.url>"}`, exactly as configured (placeholders included). A record's offset holds:

| Field | Meaning |
|-------|---------|
| `fetch_started_at` | when the fetch started (epoch ms); identifies the fetch |
| `record_index` | position of the record in the fetch |
| `window_start`, `window_end` | the fetch's time window (epoch ms), when the placeholders are used |
| `resume_url`, `resume_body` | the next page's request. Every record of a page carries the same one. |
| `fetch_completed_at` | set instead of `resume_url` when the page has no next page |

SingleStore stores the last record's offset of each successful batch, that is, of each page:

```sql
SELECT TASK_ID, `KEY`, VALUE FROM information_schema.PIPELINES_SOURCE_OFFSETS WHERE PIPELINE_NAME = 'repos';
-- {"url":"https://api.github.com/orgs/my-org/repos?per_page=100"}
-- {"record_index":99,"fetch_started_at":1796307008075,"resume_url":"https://api.github.com/organizations/1/repos?per_page=100&page=2"}
```

A fetch that returns no records stores no offset.

### Monitoring and errors

The connector's own log lines are not kept by SingleStore, so use the information schema:

```sql
SHOW PIPELINES;
SELECT BATCH_ID, BATCH_STATE, BATCH_ROWS_WRITTEN FROM information_schema.PIPELINES_BATCHES WHERE PIPELINE_NAME = 'repos' ORDER BY BATCH_ID DESC LIMIT 10;
SELECT BATCH_ID, ERROR_MESSAGE FROM information_schema.PIPELINES_ERRORS WHERE PIPELINE_NAME = 'repos';
```

- Network errors, timeouts, and HTTP 429/500/502/503/504 are retriable. Other non-2xx responses, invalid JSON or CSV, and pagination that does not move on are not.
- Either kind fails the batch. The error message names the request, the HTTP status and the start of the response body, for example `GET https://api.example.com/v1/items?page=3 returned HTTP 503: {"error": "unavailable"}`.
- The connector does not retry inside a batch. A failed request fails the batch, and the same page is requested again when the batch is retried. A retriable failure is reported after a 1 second pause, so plain Kafka Connect, which retries at once, does not hit the API in a tight loop.
- SingleStore retries a failed batch with a growing delay and restarts the task, which carries on from the last committed page. No data is skipped and nothing is loaded twice by the retry.
- If the batch still fails after `pipelines_max_retries_per_batch_partition` retries (default 4; about 40 seconds in tests), SingleStore stops the pipeline in the `Error` state (`pipelines_stop_on_error`, default `ON`). It does not restart on its own. Once the API works again, run `START PIPELINE` and it resumes from the last committed page.

### Delivery guarantees

SingleStore writes each batch and its offset in one transaction, and the connector only moves to the next page after a page fully succeeded. In tests, failed requests and failed loads were both retried without losing or duplicating data. Treat delivery as at-least-once anyway (for example `repeat` mode loads the same records every interval), and give the table a primary key with `REPLACE` or `ON DUPLICATE KEY UPDATE`.

### Memory

SingleStore starts the connector JVM with a 128 MB heap by default (engine variable `pipelines_cdc_java_heap_size`). One page is held in memory, so a very large page can run out of memory. Request smaller pages or raise `pipelines_cdc_java_heap_size`.

## Known limitations

- No retries or rate limiting inside the connector: a failing request fails the batch and SingleStore's batch retry takes over (see Monitoring and errors). Pages are requested back to back.
- Stopping a pipeline while a request is in flight waits for that request to finish, up to `rest.request.timeout.ms`.
- One endpoint per pipeline.
- See [Moving from the Airflow operator](#moving-from-the-airflow-operator) for operator features that are not covered.

## Development

```
src/main/java/com/singlestore/kafka/connect/rest/
  RestSourceConnector.java        connector: validates config, creates one task
  RestSourceConnectorConfig.java  settings and validation
  RestSourceTask.java             fetches, pages, offsets, SourceRecords
  SourceOffset.java               the offset stored for one endpoint
  RestClient.java                 HTTP requests and error classification
  RequestAuth.java                credentials, kept out of offsets and errors
  Paginator.java                  link_header, next_url, cursor, page and offset pagination
  RecordExtractor.java            finds the records in a JSON response
  CsvRecords.java                 turns a CSV response into records
  TimeWindow.java                 {window_start} / {window_end} placeholders
  Urls.java, JsonPath.java        small helpers
src/main/resources/META-INF/services/org.apache.kafka.connect.source.SourceConnector
                                  registers the short name RestSourceConnector
e2e/                              end-to-end test in a real SingleStore
```

- Unit tests: `mvn verify`. They use the JDK's built-in HTTP server as a mock API.
- End-to-end test: `e2e/run-e2e.sh`. Needs only Docker. It builds the jar, starts the `singlestoredb-dev` image and the mock API in `e2e/mock_api.py`, installs the jar, and runs every pagination type, every auth type except SSWS and raw header (covered by unit tests), POST bodies, CSV, time windows, resuming after a failed page, retries after HTTP 503, and `repeat` mode. Add `--keep` to leave the containers running.

## Release process

To release a new version, push a version tag using semantic versioning with a `v` prefix (`v<major>.<minor>.<patch>`, for example `v1.2.3`):

```bash
git tag v1.0.1
git push origin v1.0.1
```

The package version is derived from the tag (the leading `v` is stripped). This triggers the [CI workflow](.github/workflows/ci.yml), which:

- Runs tests
- Builds the connector JAR with the release version
- Signs the JAR with Azure Trusted Signing and verifies the signature
- Creates a [GitHub Release](https://github.com/singlestore-labs/kafka-connect-rest-api/releases) with auto-generated release notes and the signed JAR (`kafka-connect-rest-<version>.jar`)
