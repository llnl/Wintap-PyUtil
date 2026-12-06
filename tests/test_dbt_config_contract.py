"""Preserved offline DBT path/config checks for local and object-store inputs."""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "check_dbt_config", ROOT / "scripts/check_dbt_config.py"
)
CONFIG = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(CONFIG)


@pytest.fixture
def base_env(tmp_path):
    source = tmp_path / "source"
    (source / "raw_sensor").mkdir(parents=True)
    return {
        "HOME": os.environ.get("HOME", str(tmp_path)),
        "PATH": os.environ.get("PATH", ""),
        "WINTAP_DBT_DATASET": str(tmp_path / "out"),
        "WINTAP_DBT_DATABASE": str(tmp_path / "out/db/analytics.duckdb"),
        "WINTAP_DBT_RAW_SENSOR_DATASET": str(source),
        "WINTAP_DBT_INPUT_MODE": "raw",
        "WINTAP_DBT_START_DAY": "20261031",
        "WINTAP_DBT_END_DAY": "20261103",
    }


def test_raw_local_source_and_dataset_split(base_env):
    CONFIG.validate(base_env)
    assert not (Path(base_env["WINTAP_DBT_DATASET"]) / "raw_sensor").exists()


@pytest.mark.parametrize(
    "source",
    [
        "s3://",
        "s3:///prefix",
        "s3://user:secret@bucket/prefix",
        "s3://bucket:9000/prefix",
        "s3://bucket/prefix?x=1",
        "s3://bucket/*",
        "https://bucket/prefix",
        "file:///data",
    ],
)
def test_invalid_raw_roots_are_rejected(base_env, source):
    base_env["WINTAP_DBT_RAW_SENSOR_DATASET"] = source
    with pytest.raises(ValueError):
        CONFIG.validate(base_env)


@pytest.mark.parametrize(
    "key,value",
    [
        ("WINTAP_DBT_START_DAY", ""),
        ("WINTAP_DBT_START_DAY", "20260230"),
        ("WINTAP_DBT_END_DAY", "2026-11-03"),
        ("WINTAP_DBT_START_HOUR", "abc"),
        ("WINTAP_DBT_START_HOUR", "24"),
        ("WINTAP_DBT_END_HOUR", "-1"),
    ],
)
def test_invalid_date_window_is_rejected(base_env, key, value):
    base_env[key] = value
    with pytest.raises(ValueError):
        CONFIG.validate(base_env)


def test_s3_raw_path_requires_explicit_window(base_env):
    base_env["WINTAP_DBT_RAW_SENSOR_DATASET"] = "s3://fixture-bucket/raw"
    base_env.pop("WINTAP_DBT_START_DAY")
    base_env.pop("WINTAP_DBT_END_DAY")
    with pytest.raises(ValueError, match="START_DAY"):
        CONFIG.validate(base_env)


def test_compacted_mode_requires_operator_completeness_assertion(base_env, tmp_path):
    compacted = tmp_path / "compacted"
    compacted.mkdir()
    base_env.update(
        WINTAP_DBT_INPUT_MODE="compacted",
        WINTAP_DBT_COMPACTED_ROOT=str(compacted),
    )
    with pytest.raises(ValueError, match="COMPACTED_WINDOW_VALIDATED"):
        CONFIG.validate(base_env)
    base_env["WINTAP_DBT_COMPACTED_WINDOW_VALIDATED"] = "true"
    CONFIG.validate(base_env)


@pytest.mark.parametrize("scenario", ["valid", "list-denied"])
def test_db_t_source_s3_preflight_and_credentials(base_env, tmp_path, scenario):
    parquet = tmp_path / "fixture.parquet"
    Path(base_env["WINTAP_DBT_DATABASE"]).parent.mkdir(parents=True)
    with duckdb.connect() as conn:
        conn.execute(
            "COPY (SELECT 7::INTEGER AS pid) TO ? (FORMAT PARQUET)", [str(parquet)]
        )
    data = parquet.read_bytes()
    object_key = "data/raw_sensor/pidstat/dayPK=20261031/hourPK=09/sample.parquet"
    requests = []
    auth_headers = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def respond(self, status, body=b"", content_type="application/octet-stream"):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Type", content_type)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self):
            requests.append((self.command, self.path))
            auth_headers.append(self.headers.get("Authorization", ""))
            self.respond(200, data)

        def do_GET(self):
            requests.append((self.command, self.path))
            auth_headers.append(self.headers.get("Authorization", ""))
            query = parse_qs(urlsplit(self.path).query)
            if "list-type" in query:
                if scenario == "list-denied":
                    self.respond(
                        403,
                        b"<Error><Code>AccessDenied</Code></Error>",
                        "application/xml",
                    )
                    return
                prefix = query.get("prefix", [""])[0]
                contents = (
                    f"<Contents><Key>{object_key}</Key><Size>{len(data)}</Size>"
                    "<ETag>fixture</ETag></Contents>"
                    if object_key.startswith(prefix)
                    else ""
                )
                body = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<Name>fixture-bucket</Name><Prefix>{prefix}</Prefix>"
                    f"<IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
                )
                self.respond(200, body.encode(), "application/xml")
            else:
                byte_range = self.headers.get("Range")
                if byte_range:
                    start, end = byte_range.removeprefix("bytes=").split("-")
                    start, end = int(start), int(end) if end else len(data) - 1
                    chunk = data[start : end + 1]
                    self.send_response(206)
                    self.send_header(
                        "Content-Range", f"bytes {start}-{end}/{len(data)}"
                    )
                    self.send_header("Content-Length", str(len(chunk)))
                    self.end_headers()
                    self.wfile.write(chunk)
                else:
                    self.respond(200, data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_env.update(
        WINTAP_DBT_INPUT_MODE="raw",
        WINTAP_DBT_RAW_SENSOR_DATASET="s3://fixture-bucket/data",
        AWS_ENDPOINT_URL=f"http://127.0.0.1:{server.server_port}",
        AWS_DEFAULT_REGION="fixture-region",
        AWS_ACCESS_KEY_ID="fixture-key",
        AWS_SECRET_ACCESS_KEY="fixture-secret",
        AWS_EC2_METADATA_DISABLED="true",
        DUCKDB_USE_SSL="false",
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        DUCKDB_TMP_DIRECTORY=str(tmp_path / "duckdb-tmp"),
    )
    command = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "--log-path",
        str(tmp_path / "dbt-logs"),
        "run-operation",
        "validate_raw_sensor_source",
        "--project-dir",
        str(ROOT / "wintap_dbt"),
        "--profiles-dir",
        str(ROOT / "wintap_dbt"),
        "--target-path",
        str(tmp_path / "target"),
        "--no-partial-parse",
    ]
    try:
        result = subprocess.run(
            command,
            check=False,
            cwd=ROOT,
            env=base_env,
            capture_output=True,
            text=True,
            timeout=120,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    assert requests, result.stdout + result.stderr
    if scenario == "valid":
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Raw source check passed" in result.stdout
        assert any("Credential=fixture-key/" in header for header in auth_headers)
        assert all(
            "/dayPK=" in parse_qs(urlsplit(path).query)["prefix"][0]
            for _, path in requests
            if "list-type" in parse_qs(urlsplit(path).query)
        )
    else:
        assert result.returncode != 0
        assert (
            "403" in result.stdout + result.stderr
            or "403" in (tmp_path / "dbt-logs" / "dbt.log").read_text()
        )
