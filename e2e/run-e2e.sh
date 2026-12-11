#!/usr/bin/env bash
# End-to-end test: builds the connector and runs it inside a real SingleStore
# (the singlestoredb-dev Docker image) against the mock API in mock_api.py.
#
# Requires only Docker. On Apple silicon the SingleStore image runs under
# x86 emulation, so a full run takes several minutes.
#
# Usage: e2e/run-e2e.sh [--keep]     --keep leaves the containers running afterwards
set -euo pipefail
cd "$(dirname "$0")/.."

NET=s2rest-e2e-net
DB=s2rest-e2e-db
API=s2rest-e2e-api
PASSWORD=e2e-Passw0rd
KEEP=${1:-}

remove_containers() {
    docker rm -f "$DB" "$API" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
}
cleanup() { [ "$KEEP" = "--keep" ] || remove_containers; }
trap cleanup EXIT

sql() { docker exec -i "$DB" singlestore -p"$PASSWORD" -D e2e --batch --skip-column-names 2>&1 | grep -v -E "getopt|Warning" || true; }
api_calls() {
    local n
    n=$(docker exec "$DB" curl -s "http://$API:8000/stats" | grep -o "\"$1\": [0-9]*" | grep -o '[0-9]*$' || true)
    echo "${n:-0}"
}
pass() { echo "PASS: $1"; }
fail() { echo "FAIL: $1"; exit 1; }
expect() { [ "$2" = "$3" ] && pass "$1" || fail "$1 (expected '$3', got '$2')"; }

echo "== Building the connector"
mkdir -p .m2
docker run --rm -v "$PWD":/work -w /work -v "$PWD/.m2":/root/.m2 maven:3.9-eclipse-temurin-25 mvn -B -q clean package -DskipTests
JAR=$(ls target/kafka-connect-rest-*.jar | grep -v original)

echo "== Starting SingleStore and the mock API"
remove_containers
docker network create "$NET" >/dev/null
docker run -d --name "$API" --network "$NET" -v "$PWD/e2e":/app:ro python:3.13-alpine python -u /app/mock_api.py >/dev/null
docker run -d --name "$DB" --network "$NET" --platform linux/amd64 \
    -e ROOT_PASSWORD="$PASSWORD" -e ENABLE_STUDIO=0 ghcr.io/singlestore-labs/singlestoredb-dev:latest >/dev/null
ready=no
for _ in $(seq 1 60); do
    if docker exec "$DB" singlestore -p"$PASSWORD" -e "SELECT 1" >/dev/null 2>&1; then ready=yes; break; fi
    sleep 5
done
[ "$ready" = yes ] || fail "SingleStore did not start within 5 minutes"
echo "SingleStore $(echo 'SELECT @@memsql_version;' | docker exec -i "$DB" singlestore -p"$PASSWORD" --batch --skip-column-names 2>/dev/null)"

echo "== Installing the connector jar"
LIB=$(docker exec "$DB" sh -c 'ls -d /server/singlestoredb-server-*/extractors/lib-extractor-connect')
docker cp "$JAR" "$DB:$LIB/"
docker exec -u root "$DB" chown singlestore:singlestore "$LIB/$(basename "$JAR")"
echo "SET GLOBAL experimental_features_config = 'connector_pipelines_enabled=true'; CREATE DATABASE e2e;" \
    | docker exec -i "$DB" singlestore -p"$PASSWORD" >/dev/null 2>&1

echo "== 1. once mode: typed columns, one API call"
sql <<EOF
CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, price DECIMAL(18,4), big DECIMAL(30,0), address JSON);
CREATE PIPELINE p_items AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://$API:8000/items", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE items FORMAT JSON (id <- id, name <- name, price <- price, big <- big, address <- address);
START PIPELINE p_items FOREGROUND;
EOF
expect "3 rows loaded" "$(echo 'SELECT COUNT(*) FROM items;' | sql)" "3"
expect "unicode and emoji kept" "$(echo 'SELECT name FROM items WHERE id = 2;' | sql)" "José 🎉"
expect "21-digit integer kept exactly" "$(echo 'SELECT big FROM items WHERE id = 1;' | sql)" "123456789012345678901"
expect "nested JSON kept" "$(echo 'SELECT address FROM items WHERE id = 1;' | sql)" '{"zip":"N1"}'
expect "one API call" "$(api_calls /items)" "1"

echo "== 2. once mode: starting again does not fetch again"
echo "START PIPELINE p_items FOREGROUND;" | sql
expect "still one API call" "$(api_calls /items)" "1"
expect "still 3 rows" "$(echo 'SELECT COUNT(*) FROM items;' | sql)" "3"

echo "== 3. records path"
sql <<EOF
CREATE TABLE wrapped (id BIGINT PRIMARY KEY, city TEXT);
CREATE PIPELINE p_wrapped AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://$API:8000/wrapped", "rest.records.path": "data.items", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE wrapped FORMAT JSON (id <- id, city <- city);
START PIPELINE p_wrapped FOREGROUND;
EOF
expect "3 rows from data.items" "$(echo 'SELECT COUNT(*) FROM wrapped;' | sql)" "3"

echo "== 4. HTTP 503s fail the batch, SingleStore retries, data loads once"
docker exec "$DB" curl -s -X POST "http://$API:8000/control?fail=2" >/dev/null
sql <<EOF
CREATE TABLE flaky (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_flaky AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://$API:8000/flaky", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE flaky FORMAT JSON (id <- id);
START PIPELINE p_flaky;
EOF
for _ in $(seq 1 30); do [ "$(echo 'SELECT COUNT(*) FROM flaky;' | sql)" = "3" ] && break; sleep 3; done
echo "STOP PIPELINE p_flaky;" | sql
expect "3 rows after retries" "$(echo 'SELECT COUNT(*) FROM flaky;' | sql)" "3"
expect "two failed batches recorded" \
    "$(echo "SELECT COUNT(DISTINCT BATCH_ID) FROM information_schema.PIPELINES_ERRORS WHERE PIPELINE_NAME = 'p_flaky';" | sql)" "2"
expect "error message names the HTTP status" \
    "$(echo "SELECT COUNT(*) > 0 FROM information_schema.PIPELINES_ERRORS WHERE PIPELINE_NAME = 'p_flaky' AND ERROR_MESSAGE LIKE '%HTTP 503%';" | sql)" "1"

echo "== 5. repeat mode fetches again after the interval"
sql <<EOF
CREATE TABLE counter (id BIGINT PRIMARY KEY, fetch_no BIGINT);
CREATE PIPELINE p_counter AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://$API:8000/counter", "rest.fetch.mode": "repeat", "rest.repeat.interval.ms": "5000", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE counter FORMAT JSON (id <- id, fetch_no <- fetch_no);
START PIPELINE p_counter;
EOF
sleep 40
echo "STOP PIPELINE p_counter;" | sql
calls=$(api_calls /counter)
[ "$calls" -ge 3 ] && [ "$calls" -le 9 ] && pass "fetched $calls times in 40s with a 5s interval" \
    || fail "expected 3-9 fetches in 40s with a 5s interval, got $calls"
expect "upsert keeps 2 rows" "$(echo 'SELECT COUNT(*) FROM counter;' | sql)" "2"
latest=$(echo 'SELECT MIN(fetch_no) FROM counter;' | sql)
[ "$latest" -ge 2 ] && pass "rows were replaced by a later fetch (fetch_no=$latest)" \
    || fail "expected rows from a later fetch, got fetch_no=$latest"

echo "== 6. page pagination: one batch per page, FOREGROUND reads every page"
sql <<'EOF'
CREATE TABLE paged (id BIGINT PRIMARY KEY, name TEXT);
CREATE PIPELINE p_paged AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/paged?size=2&page=1", "rest.pagination.type": "page",
  "rest.pagination.page.size": "2", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE paged FORMAT JSON (id <- id, name <- name);
START PIPELINE p_paged FOREGROUND;
EOF
expect "5 rows from 3 pages" "$(echo 'SELECT COUNT(*) FROM paged;' | sql)" "5"
expect "3 API calls" "$(api_calls /paged)" "3"
expect "3 batches with rows" \
    "$(echo "SELECT COUNT(*) FROM information_schema.PIPELINES_BATCHES WHERE PIPELINE_NAME = 'p_paged' AND BATCH_STATE = 'Succeeded';" | sql)" "3"

echo "== 7. link header pagination"
sql <<'EOF'
CREATE TABLE linked (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_link AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/link", "rest.pagination.type": "link_header", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE linked FORMAT JSON (id <- id);
START PIPELINE p_link FOREGROUND;
EOF
expect "5 rows" "$(echo 'SELECT COUNT(*) FROM linked;' | sql)" "5"

echo "== 8. bearer auth + cursor pagination with an empty page in the middle"
sql <<'EOF'
CREATE TABLE cursored (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_cursor AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/cursor", "rest.records.path": "data",
  "rest.pagination.type": "cursor", "rest.pagination.cursor.path": "next", "rest.pagination.param": "cursor",
  "rest.auth.type": "bearer", "output.value.field": ""}'
CREDENTIALS '{"rest.auth.token": "e2e-token"}'
REPLACE INTO TABLE cursored FORMAT JSON (id <- id);
START PIPELINE p_cursor FOREGROUND;
EOF
expect "5 rows, not cut short by the empty page" "$(echo 'SELECT COUNT(*) FROM cursored;' | sql)" "5"
# SingleStore shows CREDENTIALS to SUPER users such as root, and redacts them for everyone else.
echo "CREATE USER viewer IDENTIFIED BY 'Viewer-Pw1'; GRANT SELECT, SHOW PIPELINE ON e2e.* TO viewer;" | sql
shown=$(echo 'SHOW CREATE PIPELINE p_cursor;' | docker exec -i "$DB" singlestore -u viewer -pViewer-Pw1 -D e2e --batch --skip-column-names 2>/dev/null || true)
expect "token redacted for a user without SUPER" "$(echo "$shown" | grep -o -E 'CREDENTIALS <CREDENTIALS REDACTED>|e2e-token')" "CREDENTIALS <CREDENTIALS REDACTED>"

echo "== 9. basic auth + POST body with the page number in the body + has-more flag"
sql <<'EOF'
CREATE TABLE searched (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_search AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/search", "rest.method": "POST",
  "rest.body": "{\\"page\\": 1, \\"pageSize\\": 2}", "rest.records.path": "items",
  "rest.pagination.type": "page", "rest.pagination.target": "body", "rest.pagination.has.more.path": "hasMore",
  "rest.auth.type": "basic", "output.value.field": ""}'
CREDENTIALS '{"rest.auth.username": "e2e-user", "rest.auth.password": "e2e-pass"}'
REPLACE INTO TABLE searched FORMAT JSON (id <- id);
START PIPELINE p_search FOREGROUND;
EOF
expect "5 rows" "$(echo 'SELECT COUNT(*) FROM searched;' | sql)" "5"
expect "3 POST requests" "$(api_calls /search)" "3"

echo "== 10. API key in the query string + offset pagination; the key is never stored"
sql <<'EOF'
CREATE TABLE keyed (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_keyed AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/keyed?limit=2&offset=0", "rest.pagination.type": "offset",
  "rest.pagination.page.size": "2", "rest.auth.type": "query_param", "rest.auth.query.param": "api_key",
  "output.value.field": ""}'
CREDENTIALS '{"rest.auth.token": "e2e-key"}'
REPLACE INTO TABLE keyed FORMAT JSON (id <- id);
START PIPELINE p_keyed FOREGROUND;
EOF
expect "5 rows" "$(echo 'SELECT COUNT(*) FROM keyed;' | sql)" "5"
expect "key not in stored offsets" \
    "$(echo "SELECT COUNT(*) FROM information_schema.PIPELINES_SOURCE_OFFSETS WHERE PIPELINE_NAME = 'p_keyed' AND VALUE LIKE '%e2e-key%';" | sql)" "0"
expect "offsets were stored" \
    "$(echo "SELECT COUNT(*) > 0 FROM information_schema.PIPELINES_SOURCE_OFFSETS WHERE PIPELINE_NAME = 'p_keyed';" | sql)" "1"

echo "== 11. CSV response"
sql <<'EOF'
CREATE TABLE report (id BIGINT PRIMARY KEY, name TEXT);
CREATE PIPELINE p_csv AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/report.csv", "rest.response.format": "csv",
  "rest.csv.delimiter": ";", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE report FORMAT JSON (id <- id, name <- name);
START PIPELINE p_csv FOREGROUND;
EOF
expect "2 rows" "$(echo 'SELECT COUNT(*) FROM report;' | sql)" "2"
expect "quoted value with delimiter and emoji" "$(echo 'SELECT name FROM report WHERE id = 2;' | sql)" "Zoë; 🎉"

echo "== 12. a failed page resumes from that page, not from the start"
# Two failures: the first is absorbed while reading ahead, the second fails a batch.
docker exec "$DB" curl -s -X POST "http://$API:8000/control?fail_page2=2" >/dev/null
sql <<'EOF'
CREATE TABLE resumed (id BIGINT PRIMARY KEY);
CREATE PIPELINE p_resume AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/paged?size=2&page=1", "rest.pagination.type": "page",
  "rest.pagination.page.size": "2", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE resumed FORMAT JSON (id <- id);
START PIPELINE p_resume;
EOF
for _ in $(seq 1 30); do [ "$(echo 'SELECT COUNT(*) FROM resumed;' | sql)" = "5" ] && break; sleep 3; done
echo "STOP PIPELINE p_resume;" | sql
expect "5 rows" "$(echo 'SELECT COUNT(*) FROM resumed;' | sql)" "5"
# Scenario 6 already requested each page once.
expect "page 1 requested once by this pipeline" "$(api_calls '/paged?page=1')" "2"
expect "page 2 requested again after each failure" "$(api_calls '/paged?page=2')" "4"
expect "one failed batch, resumed from page 2" \
    "$(echo "SELECT COUNT(DISTINCT BATCH_ID) FROM information_schema.PIPELINES_ERRORS WHERE PIPELINE_NAME = 'p_resume';" | sql)" "1"

echo "== 13. time window: each fetch starts where the previous one ended"
sql <<'EOF'
CREATE TABLE windows (id BIGINT PRIMARY KEY, since BIGINT, until BIGINT);
CREATE PIPELINE p_window AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/window?since={window_start}&until={window_end}",
  "rest.window.start.initial": "PT1H", "rest.window.format": "epoch_seconds",
  "rest.fetch.mode": "repeat", "rest.repeat.interval.ms": "5000", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE windows FORMAT JSON (id <- id, since <- since, until <- until);
START PIPELINE p_window;
EOF
sleep 30
echo "STOP PIPELINE p_window;" | sql
windows=$(echo 'SELECT COUNT(*) FROM windows;' | sql)
[ "$windows" -ge 3 ] && pass "$windows fetches" || fail "expected at least 3 fetches, got $windows"
expect "first window is the hour before the first fetch" "$(echo 'SELECT until - since FROM windows WHERE id = 1;' | sql)" "3600"
expect "every later window starts where the previous ended" \
    "$(echo 'SELECT COUNT(*) FROM windows a JOIN windows b ON b.id = a.id + 1 AND b.since = a.until;' | sql)" "$((windows - 1))"

echo "== 14. invalid settings fail CREATE PIPELINE with a clear message"
error=$(sql <<'EOF'
CREATE PIPELINE p_invalid AS LOAD DATA CONNECTOR 'RestSourceConnector'
CONFIG '{"rest.url": "http://s2rest-e2e-api:8000/paged?size=2", "rest.pagination.type": "page",
  "rest.pagination.page.size": "2", "output.value.field": ""}'
CREDENTIALS '{}'
REPLACE INTO TABLE paged FORMAT JSON (id <- id);
EOF
)
echo "$error" | grep -q "Add the first page" && pass "CREATE PIPELINE fails with: $(echo "$error" | grep -o 'Invalid value.*' | head -c 160)" \
    || fail "expected a clear error, got: $error"
expect "pipeline was not created" "$(echo "SELECT COUNT(*) FROM information_schema.PIPELINES WHERE PIPELINE_NAME = 'p_invalid';" | sql)" "0"

echo "== All end-to-end checks passed"
