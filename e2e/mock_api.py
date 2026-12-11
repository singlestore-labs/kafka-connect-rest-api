"""Mock REST API for the end-to-end tests. Standard library only.

Single-request endpoints:
  GET  /items          JSON array of 3 records (unicode, decimals, nested values, nulls)
  GET  /wrapped        the same records nested under data.items
  GET  /counter        2 records whose fetch_no goes up by one on every request
  GET  /flaky          503 while a failure budget is left (see /control), then the records

Paginated endpoints, all serving the same 5 records:
  GET  /paged?size=&page=        page numbers from 1; fails page 2 while fail_page2 > 0
  GET  /link?page=               2 per page, next page in a Link header
  GET  /cursor?cursor=           needs "Authorization: Bearer e2e-token"; the second page is empty
  POST /search {"page", "pageSize"}  needs basic auth e2e-user / e2e-pass; returns hasMore
  GET  /keyed?limit=&offset=     needs ?api_key=e2e-key

Other:
  GET  /report.csv     semicolon-separated CSV
  GET  /window?since=&until=   one record echoing the time window it was asked for
  GET  /stats          number of requests seen per path
  POST /control?fail=N&fail_page2=N   set the failure budgets
"""

import base64
import json
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

RECORDS = [
    {"id": 1, "name": "Ada", "city": "London", "price": 19.990, "big": 123456789012345678901,
     "active": True, "tags": ["a", "b"], "address": {"zip": "N1"}, "note": None},
    {"id": 2, "name": "José 🎉", "city": "São Paulo", "price": 0.1, "big": 1,
     "active": False, "tags": [], "address": {"zip": "01000"}, "note": "second"},
    {"id": 3, "name": "Zoë", "city": "Zürich", "price": 1e3, "big": -5,
     "active": True, "tags": ["c"], "address": None, "note": ""},
]
ITEMS = [{"id": i, "name": f"item {i}"} for i in range(1, 6)]
BASIC = "Basic " + base64.b64encode(b"e2e-user:e2e-pass").decode()

requests_seen = Counter()
state = {"counter": 0, "fail": 0, "fail_page2": 0, "window": 0}


def page_of(page, size):
    return ITEMS[(page - 1) * size:page * size]


class Handler(BaseHTTPRequestHandler):

    def do_GET(self):
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        path = url.path
        requests_seen[path] += 1

        if path == "/items":
            self._send(200, RECORDS)
        elif path == "/wrapped":
            self._send(200, {"meta": {"count": len(RECORDS)}, "data": {"items": RECORDS}})
        elif path == "/counter":
            state["counter"] += 1
            self._send(200, [{"id": i, "fetch_no": state["counter"]} for i in (1, 2)])
        elif path == "/flaky":
            if state["fail"] > 0:
                state["fail"] -= 1
                self._send(503, {"error": "temporarily unavailable"})
            else:
                self._send(200, RECORDS)
        elif path == "/paged":
            page, size = int(query["page"]), int(query["size"])
            requests_seen[f"/paged?page={page}"] += 1
            if page == 2 and state["fail_page2"] > 0:
                state["fail_page2"] -= 1
                self._send(503, {"error": "temporarily unavailable"})
            else:
                self._send(200, page_of(page, size))
        elif path == "/link":
            page = int(query.get("page", "1"))
            headers = {}
            if page * 2 < len(ITEMS):
                headers["Link"] = f'</link?page={page + 1}>; rel="next", </link?page=1>; rel="first"'
            self._send(200, page_of(page, 2), headers)
        elif path == "/cursor":
            if self.headers.get("Authorization") != "Bearer e2e-token":
                self._send(401, {"error": "missing or wrong bearer token"})
            elif "cursor" not in query:
                self._send(200, {"data": ITEMS[0:2], "next": "c2"})
            elif query["cursor"] == "c2":
                self._send(200, {"data": [], "next": "c3"})
            else:
                self._send(200, {"data": ITEMS[2:], "next": None})
        elif path == "/keyed":
            if query.get("api_key") != "e2e-key":
                self._send(401, {"error": "missing or wrong api_key"})
            else:
                offset, limit = int(query["offset"]), int(query["limit"])
                self._send(200, ITEMS[offset:offset + limit])
        elif path == "/report.csv":
            self._send_text(200, "id;name\r\n1;Ada\r\n2;\"Zoë; 🎉\"\r\n", "text/csv; charset=utf-8")
        elif path == "/window":
            state["window"] += 1
            self._send(200, [{"id": state["window"], "since": int(query["since"]), "until": int(query["until"])}])
        elif path == "/stats":
            self._send(200, dict(requests_seen))
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        url = urlparse(self.path)
        query = parse_qs(url.query)
        requests_seen[url.path] += 1
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))

        if url.path == "/search":
            if self.headers.get("Authorization") != BASIC:
                self._send(401, {"error": "missing or wrong basic credentials"})
                return
            request = json.loads(body)
            page, size = request["page"], request["pageSize"]
            self._send(200, {"items": page_of(page, size), "hasMore": page * size < len(ITEMS)})
        elif url.path == "/control":
            for key in ("fail", "fail_page2"):
                if key in query:
                    state[key] = int(query[key][0])
            self._send(200, state)
        else:
            self._send(404, {"error": "not found"})

    def _send(self, status, payload, headers=None):
        self._send_text(status, json.dumps(payload, ensure_ascii=False), "application/json; charset=utf-8", headers)

    def _send_text(self, status, text, content_type, headers=None):
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
