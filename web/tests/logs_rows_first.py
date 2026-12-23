#!/usr/bin/env python3
"""Browser regression fixture for the Logs rows-first UI.

Covers the states that matter for #74/#77:
  * rows render while the activity request is held open;
  * rows stay rendered when activity fails;
  * a late activity response for an older query is discarded;
  * switching workspaces starts new rows and activity, with its own cold approval;
  * cold-tier confirmation gates both the rows and activity requests.

The app is the production build (`web/dist`); API calls are served by a local
threaded fake so the test can hold or fail only the activity request.
"""
import json
import os
import threading
import time
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1] / "dist"
DEFAULT_SQL = "| last 1h"
LOCK = threading.Lock()
STATE = {
    "fail_activity": False,
    "cloud": False,
    "hold": {},          # (workspace, sql) -> threading.Event
    "requests": [],      # (kind, sql, workspace, tiers)
}
TOTALS = {DEFAULT_SQL: 3, "STALE_A": 3, "STALE_B": 7, "COLD_QUERY": 5}

CONFIG = {
    "mode": "onprem",
    "apiBaseUrl": "",
    "useMocks": False,
    "wire": "json",
    "auth": {"kind": "none"},
    "orgs": [{"id": "acme", "name": "Acme"}],
    "environments": [
        {"id": "prod", "label": "prod", "region": "local", "bucket": "s3://logs"}
    ],
    "features": {},
}


def reset(fail_activity=False, cloud=False):
    with LOCK:
        STATE["fail_activity"] = fail_activity
        STATE["cloud"] = cloud
        STATE["hold"] = {}
        STATE["requests"] = []


def record(kind, sql, workspace, tiers):
    with LOCK:
        STATE["requests"].append((kind, sql, workspace, tuple(tiers)))


def request_count(kind, sql=None, workspace=None, tier=None):
    with LOCK:
        return sum(
            1 for k, s, w, tiers in STATE["requests"]
            if k == kind and (sql is None or s == sql)
            and (workspace is None or w == workspace) and (tier is None or tier in tiers)
        )


def wait_for(predicate, timeout=5.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {what}")


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(ROOT), **kwargs)

    def log_message(self, *_):
        pass

    def _json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/config.json":
            with LOCK:
                cloud = STATE["cloud"]
            config = CONFIG
            if cloud:
                config = {
                    **CONFIG, "mode": "cloud",
                    "environments": [*CONFIG["environments"], {
                        "id": "staging", "label": "Staging", "region": "local", "bucket": "s3://staging",
                    }],
                }
            return self._json(200, config)
        if self.path == "/" or not (ROOT / self.path.lstrip("/")).exists():
            self.path = "/index.html"
        return super().do_GET()

    def do_POST(self):
        length = int(self.headers.get("content-length", 0))
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            body = {}
        sql = str(body.get("sql", DEFAULT_SQL))
        tiers = body.get("tiers", ())
        parts = self.path.split("/")
        workspace = parts[5] if len(parts) > 6 and parts[:5] == ["", "v1", "org", "acme", "env"] else None

        if self.path.endswith("/query/activity"):
            record("activity", sql, workspace, tiers)
            with LOCK:
                fail = STATE["fail_activity"]
                held = STATE["hold"].get((workspace, sql))
            if held is not None:
                # A held response is deliberately released by the caller.
                held.wait(timeout=30)
            if fail:
                return self._json(500, {"error": "activity unavailable"})
            total = 11 if workspace == "staging" else TOTALS.get(sql, 3)
            return self._json(
                200,
                {
                    "histogram": [{"bucket": 0, "total": total, "errors": 1}],
                    "stats": {
                        "events": total,
                        "files": 1,
                        "elapsedMs": 1,
                        "engine": "datafusion",
                    },
                },
            )
        if self.path.endswith("/query/estimate"):
            return self._json(
                200, {"scanGB": 0.5, "costUsd": 0.2, "coldRestore": True}
            )
        if self.path.endswith("/query"):
            record("rows", sql, workspace, tiers)
            if body.get("histogram") is not False:
                return self._json(400, {"error": "expected rows-only request"})
            marker = f"{workspace} {sql}" if workspace else sql
            rows = [
                {
                    "ts": "2026-11-27T00:00:01.000Z",
                    "level": "ERROR",
                    "service": "checkout",
                    "status": 500,
                    "message": f"{marker} failed 1",
                    "trace_id": "a1",
                    "attrs_json": '{"region":"us-east-1","host":"node-01"}',
                },
                {
                    "ts": "2026-11-27T00:00:02.000Z",
                    "level": "ERROR",
                    "service": "checkout",
                    "status": 500,
                    "message": f"{marker} failed 2",
                    "trace_id": "a2",
                    "attrs_json": '{"region":"us-east-1","host":"node-02"}',
                },
            ]
            return self._json(
                200,
                {
                    "rows": rows,
                    "stats": {
                        "events": 2,
                        "scannedBytes": 10,
                        "elapsedMs": 1,
                        "engine": "datafusion",
                        "files": 1,
                        "eventsExact": False,
                    },
                    "histogram": [],
                },
            )
        return self._json(404, {"error": "not found"})


def open_app(browser, port):
    page = browser.new_page()
    page.goto(f"http://127.0.0.1:{port}/acme/prod/logs", wait_until="domcontentloaded")
    page.wait_for_selector(".logs-row", timeout=10000)
    return page


def wait_rows(page, marker):
    page.wait_for_function(
        "marker => Array.from(document.querySelectorAll('.logs-row'))"
        ".some(e => e.innerText.includes(marker))",
        arg=marker,
        timeout=10000,
    )


def chart_text(page):
    return page.locator(".logs-activity").inner_text()


def test_held(browser, port):
    reset()
    with LOCK:
        ev = threading.Event()
        STATE["hold"][None, DEFAULT_SQL] = ev
    page = open_app(browser, port)
    try:
        assert page.locator("#logs-results-title span").inner_text() == "2"
        wait_for(lambda: "Loading event volume" in chart_text(page), what="chart loading")
        ev.set()
        page.wait_for_function(
            "() => document.querySelector('.logs-activity')?.innerText.includes('3 events')",
            timeout=10000,
        )
    finally:
        ev.set()
        page.close()


def test_failure(browser, port):
    reset(fail_activity=True)
    page = open_app(browser, port)
    try:
        assert page.locator("#logs-results-title span").inner_text() == "2"
        page.wait_for_function(
            "() => document.querySelector('.logs-activity')?.innerText.includes('Event volume unavailable')",
            timeout=10000,
        )
        assert page.locator(".logs-row").count() >= 2
    finally:
        page.close()


def test_stale(browser, port):
    reset()
    with LOCK:
        ev = threading.Event()
        STATE["hold"][None, "STALE_A"] = ev
    page = open_app(browser, port)
    try:
        page.fill("#log-query", "STALE_A")
        page.locator(".logs-run").click()
        wait_rows(page, "STALE_A")
        wait_for(
            lambda: request_count("activity", "STALE_A") == 1,
            what="held activity request A",
        )

        page.fill("#log-query", "STALE_B")
        page.locator(".logs-run").click()
        wait_rows(page, "STALE_B")
        page.wait_for_function(
            "() => document.querySelector('.logs-activity')?.innerText.includes('7 events')",
            timeout=10000,
        )

        ev.set()  # late response for A must not replace B's chart
        time.sleep(0.3)
        assert "7 events" in chart_text(page)
        assert "STALE_B failed" in page.locator(".logs-row").first.inner_text()
    finally:
        ev.set()
        page.close()


def test_local_filters_and_sql(browser, port):
    reset()
    page = open_app(browser, port)
    try:
        page.wait_for_selector(".logs-histogram")
        search = page.get_by_role("searchbox")
        search.fill("A2")
        assert page.locator(".logs-message").count() == 1
        assert "failed 2" in page.locator(".logs-message").inner_text()
        search.fill("failed 1")
        assert "failed 1" in page.locator(".logs-message").inner_text()
        assert request_count("rows") == request_count("activity") == 1

        # A tabular projection must neither scan for activity nor keep the
        # previous log histogram visible when the resource is disabled.
        sql = "SELECT level, message FROM logs"
        page.fill("#log-query", sql)
        page.locator(".logs-run").click()
        page.wait_for_selector(".sql-table .logs-row")
        assert page.locator(".logs-activity").count() == 0
        assert request_count("rows", sql) == 1
        assert request_count("activity", sql) == 0
    finally:
        page.close()


def test_cold_gate(browser, port):
    reset()
    page = open_app(browser, port)
    try:
        page.locator("[data-tier=cold]").click()
        page.fill("#log-query", "COLD_QUERY")
        page.locator(".logs-run").click()
        page.wait_for_selector(".log-dialog", timeout=10000)
        assert "Run this cold-tier query?" in page.locator(".log-dialog").inner_text()
        assert request_count("rows", "COLD_QUERY") == 0
        assert request_count("activity", "COLD_QUERY") == 0

        page.get_by_role("button", name="Run cold query").click()
        wait_rows(page, "COLD_QUERY")
        page.wait_for_function(
            "() => document.querySelector('.logs-activity')?.innerText.includes('5 events')",
            timeout=10000,
        )
        assert request_count("rows", "COLD_QUERY") == 1
        assert request_count("activity", "COLD_QUERY") == 1
    finally:
        page.close()


def test_workspace_switch(browser, port):
    reset(cloud=True)
    held = threading.Event()
    with LOCK:
        STATE["hold"]["prod", "COLD_QUERY"] = held
    page = open_app(browser, port)
    try:
        page.locator("[data-tier=cold]").click()
        page.fill("#log-query", "COLD_QUERY")
        page.locator(".logs-run").click()
        page.get_by_role("button", name="Run cold query").click()
        wait_rows(page, "prod COLD_QUERY")
        wait_for(
            lambda: request_count("activity", "COLD_QUERY", workspace="prod", tier="cold") == 1,
            what="approved cold activity in the first workspace",
        )

        page.locator(".switcher button.workspace").click()
        page.locator(".switch-menu button").filter(has_text="Staging").click()
        page.wait_for_url("**/acme/staging/logs")
        wait_for(lambda: request_count("rows", workspace="staging") > 0, what="first staging request")
        assert request_count("rows", workspace="staging", tier="cold") == 0, "approval leaked across workspaces"
        assert request_count("activity", workspace="staging", tier="cold") == 0
        wait_rows(page, "staging " + DEFAULT_SQL)
        page.wait_for_function(
            "() => document.querySelector('.logs-activity')?.innerText.includes('11 events')",
            timeout=10000,
        )
        with page.expect_response(
            lambda response: response.url.endswith("/v1/org/acme/env/prod/query/activity")
            and response.request.post_data_json["sql"] == "COLD_QUERY"
        ):
            held.set()

        assert "11 events" in chart_text(page)
        assert "staging " + DEFAULT_SQL in page.locator(".logs-row").first.inner_text()
        assert request_count("rows", workspace="staging", tier="cold") == 0
        assert request_count("activity", workspace="staging", tier="cold") == 0
    finally:
        held.set()
        page.close()


def main():
    if not (ROOT / "index.html").exists():
        raise SystemExit("build the web app first: npm --prefix web run build")
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    executable = os.environ.get("CHROMIUM")
    try:
        with sync_playwright() as p:
            launch = {"headless": True}
            if executable:
                launch["executable_path"] = executable
            browser = p.chromium.launch(**launch)
            try:
                test_held(browser, port)
                test_failure(browser, port)
                test_stale(browser, port)
                test_local_filters_and_sql(browser, port)
                test_cold_gate(browser, port)
                test_workspace_switch(browser, port)
            finally:
                browser.close()
    finally:
        server.shutdown()
    print("logs rows-first browser fixture: held/failed/stale/filters/SQL/cold/workspace OK")


if __name__ == "__main__":
    main()
