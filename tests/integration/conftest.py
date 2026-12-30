"""A real PostgreSQL and a local stand-in for both sources, which can be told to misbehave."""

import hashlib
import json
import os
import re
import threading
from collections import Counter
from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from pipeline import warehouse, weather
from pipeline.config import Settings

DSN = os.environ.get("TEST_DSN", "postgresql://warehouse:warehouse@localhost:5433/warehouse")
TEST_DB = "pipeline_test"


class Sources:
    """Day files by (station, day), and a list of statuses to answer with first."""

    def __init__(self):
        self.files: dict[tuple[int, date], bytes] = {}
        self.outages: list[int] = []
        self.answers = Counter()

    def answer(self, handler: BaseHTTPRequestHandler) -> tuple[int, dict, bytes]:
        if self.outages:
            return self.outages.pop(0), {}, b"injected outage"
        url = urlparse(handler.path)
        if match := re.search(r"location-(\d+)-(\d{8})\.csv\.gz$", url.path):
            key = int(match[1]), datetime.strptime(match[2], "%Y%m%d").date()
            if key not in self.files:
                return 404, {}, b""
            etag = f'"{hashlib.md5(self.files[key]).hexdigest()}"'
            if handler.headers.get("If-None-Match") == etag:
                return 304, {"ETag": etag}, b""
            return 200, {"ETag": etag}, self.files[key]
        query = parse_qs(url.query)
        start, end = (date.fromisoformat(query[k][0]) for k in ("start_date", "end_date"))
        hours = 24 * ((end - start).days + 1)
        first = datetime(start.year, start.month, start.day)
        hourly = {"time": [f"{first + timedelta(hours=h):%Y-%m-%dT%H:%M}" for h in range(hours)]}
        hourly |= {name: [20 + h % 5 for h in range(hours)] for name in weather.VARIABLES}
        return 200, {}, json.dumps({"hourly": hourly}).encode()


@pytest.fixture
def sources():
    state = Sources()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            status, headers, body = state.answer(self)
            state.answers[status] += 1
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    state.url = f"http://127.0.0.1:{server.server_port}"
    yield state
    server.shutdown()


@pytest.fixture
def settings(sources, tmp_path, monkeypatch):
    """Settings for a scratch database that is dropped and recreated for each test."""
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(f"drop database if exists {TEST_DB} with (force)")
        admin.execute(f"create database {TEST_DB}")
    monkeypatch.setenv("WAREHOUSE_DB", TEST_DB)
    for name, key in (
        ("HOST", "host"),
        ("PORT", "port"),
        ("USER", "user"),
        ("PASSWORD", "password"),
    ):
        monkeypatch.setenv(f"WAREHOUSE_{name}", conninfo_to_dict(DSN)[key])
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "logs"))
    test_settings = Settings(
        warehouse_dsn=make_conninfo(DSN, dbname=TEST_DB),
        openaq_url=sources.url,
        open_meteo_url=sources.url,
        export_path=tmp_path / "latest.json",
    )
    with warehouse.connect(test_settings.warehouse_dsn) as conn:
        warehouse.prepare(conn)
    return test_settings


@pytest.fixture
def query(settings):
    def run(sql: str) -> list[tuple]:
        with warehouse.connect(settings.warehouse_dsn) as conn:
            return conn.execute(sql).fetchall()

    return run
