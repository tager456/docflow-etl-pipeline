"""DocFlow ETL Pipeline — Schema validation, deduplication, and batch persistence for ML/NLP datasets."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable

EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
PHONE_RE = re.compile(r"\+?\d[\d\-\s()]{7,}\d")
WHITESPACE_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class ValidationRule:
    min_chars: int = 12
    max_chars: int = 20_000
    allowed_splits: tuple[str, ...] = ("train", "val", "test")
    redact_pii: bool = True


@dataclass
class NormalizedRecord:
    record_id: str
    source: str
    split: str
    text: str
    token_estimate: int
    content_hash: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class BatchReport:
    batch_id: str
    processed_at: str
    total_input: int
    accepted: int
    duplicates_dropped: int
    rejected: int
    errors: list[dict[str, str]]
    records: list[NormalizedRecord]


def clean_text(raw: str, redact_pii: bool = True) -> str:
    text = WHITESPACE_RE.sub(" ", raw).strip()
    if redact_pii:
        text = EMAIL_RE.sub("[EMAIL]", text)
        text = PHONE_RE.sub("[PHONE]", text)
    return text


def compute_hash(text: str) -> str:
    return hashlib.sha256(text.lower().encode("utf-8")).hexdigest()


class DatasetETLPipeline:
    """Deterministic preprocessing and validation pipeline for text/JSON records."""

    def __init__(self, db_path: str = ":memory:", rule: ValidationRule | None = None) -> None:
        self.rule = rule or ValidationRule()
        self.conn = sqlite3.connect(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS batches (
                batch_id TEXT PRIMARY KEY,
                processed_at TEXT NOT NULL,
                total_input INTEGER NOT NULL,
                accepted INTEGER NOT NULL,
                duplicates_dropped INTEGER NOT NULL,
                rejected INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS records (
                content_hash TEXT PRIMARY KEY,
                batch_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                source TEXT NOT NULL,
                split TEXT NOT NULL,
                token_estimate INTEGER NOT NULL,
                payload_json TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def ingest_batch(self, batch_id: str, raw_items: Iterable[dict[str, Any]]) -> BatchReport:
        items = list(raw_items)
        accepted_records: list[NormalizedRecord] = []
        errors: list[dict[str, str]] = []
        duplicates = 0

        cur = self.conn.cursor()
        seen_hashes: set[str] = {
            row[0] for row in cur.execute("SELECT content_hash FROM records").fetchall()
        }

        for idx, item in enumerate(items):
            rec_id = str(item.get("id") or f"{batch_id}-{idx:04d}")
            raw_text = item.get("text")
            if not isinstance(raw_text, str) or not raw_text.strip():
                errors.append({"id": rec_id, "reason": "missing_or_empty_text"})
                continue

            cleaned = clean_text(raw_text, redact_pii=self.rule.redact_pii)
            if len(cleaned) < self.rule.min_chars:
                errors.append({"id": rec_id, "reason": f"text_too_short(<{self.rule.min_chars})"})
                continue
            if len(cleaned) > self.rule.max_chars:
                errors.append({"id": rec_id, "reason": f"text_too_long(>{self.rule.max_chars})"})
                continue

            split = str(item.get("split") or "train").lower()
            if split not in self.rule.allowed_splits:
                errors.append({"id": rec_id, "reason": f"invalid_split:{split}"})
                continue

            digest = compute_hash(cleaned)
            if digest in seen_hashes:
                duplicates += 1
                continue

            seen_hashes.add(digest)
            source = str(item.get("source") or "api_ingest")
            token_est = max(1, round(len(cleaned.split()) * 1.3))
            meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}

            norm = NormalizedRecord(
                record_id=rec_id,
                source=source,
                split=split,
                text=cleaned,
                token_estimate=token_est,
                content_hash=digest,
                metadata=meta,
            )
            accepted_records.append(norm)

        processed_at = datetime.now(timezone.utc).isoformat()
        cur.execute(
            """
            INSERT OR REPLACE INTO batches
            (batch_id, processed_at, total_input, accepted, duplicates_dropped, rejected)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (batch_id, processed_at, len(items), len(accepted_records), duplicates, len(errors)),
        )
        cur.executemany(
            """
            INSERT INTO records
            (content_hash, batch_id, record_id, source, split, token_estimate, payload_json)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r.content_hash,
                    batch_id,
                    r.record_id,
                    r.source,
                    r.split,
                    r.token_estimate,
                    json.dumps(asdict(r), ensure_ascii=False),
                )
                for r in accepted_records
            ],
        )
        self.conn.commit()

        return BatchReport(
            batch_id=batch_id,
            processed_at=processed_at,
            total_input=len(items),
            accepted=len(accepted_records),
            duplicates_dropped=duplicates,
            rejected=len(errors),
            errors=errors,
            records=accepted_records,
        )

    def list_batches(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT batch_id, processed_at, total_input, accepted, duplicates_dropped, rejected
            FROM batches ORDER BY processed_at DESC
            """
        ).fetchall()
        keys = ("batch_id", "processed_at", "total_input", "accepted", "duplicates_dropped", "rejected")
        return [dict(zip(keys, row)) for row in rows]
