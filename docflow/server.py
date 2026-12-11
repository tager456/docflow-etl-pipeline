"""Lightweight HTTP JSON REST API for DocFlow ETL ingestion and batch telemetry."""

from __future__ import annotations

import json
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from .pipeline import DatasetETLPipeline


def dispatch_request(
    pipeline: DatasetETLPipeline,
    method: str,
    path: str,
    raw_body: bytes = b"",
) -> tuple[int, dict[str, Any]]:
    """Framework-agnostic router for unit testing and HTTP serving."""
    if method == "GET" and path == "/health":
        return int(HTTPStatus.OK), {"status": "ok", "service": "docflow-etl-pipeline"}
    if method == "GET" and path == "/v1/batches":
        return int(HTTPStatus.OK), {"batches": pipeline.list_batches()}
    if method == "POST" and path == "/v1/ingest":
        try:
            payload = json.loads(raw_body.decode("utf-8"))
            batch_id = str(payload["batch_id"])
            records = payload["records"]
            if not isinstance(records, list):
                raise ValueError("records must be a JSON array")
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}
        report = pipeline.ingest_batch(batch_id=batch_id, raw_items=records)
        return int(HTTPStatus.OK), asdict(report)
    return int(HTTPStatus.NOT_FOUND), {"error": "not_found"}


def make_handler(pipeline: DatasetETLPipeline) -> type[BaseHTTPRequestHandler]:
    class ETLRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args: Any) -> None:  # noqa: D401
            return

        def do_GET(self) -> None:  # noqa: N802
            status, payload = dispatch_request(pipeline, "GET", self.path)
            self._send_json(status, payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            status, payload = dispatch_request(pipeline, "POST", self.path, raw)
            self._send_json(status, payload)

    return ETLRequestHandler


def run_server(host: str = "0.0.0.0", port: int = 8080, db_path: str = "docflow.db") -> None:
    pipeline = DatasetETLPipeline(db_path=db_path)
    server = HTTPServer((host, port), make_handler(pipeline))
    server.serve_forever()


if __name__ == "__main__":
    run_server()
