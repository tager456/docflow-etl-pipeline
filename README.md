# DocFlow ETL Pipeline

Deterministic Python data preprocessing, PII sanitization, SHA-256 deduplication, and REST ingestion service for ML/NLP evaluation datasets and structured document pipelines.

## Features
- **Schema & Split Validation:** Enforces configurable length bounds, split partitions (`train` / `val` / `test`), and structured error reporting.
- **Deterministic Deduplication:** SHA-256 content hashing across historical batches backed by SQLite persistence.
- **PII Redaction:** Automatic masking of email addresses and phone numbers prior to dataset storage.
- **HTTP JSON API:** Zero-dependency REST endpoints (`GET /health`, `POST /v1/ingest`, `GET /v1/batches`) and containerized Docker deployment.

## Quickstart

```bash
# Run automated unit & API integration tests
python3 -m unittest discover -s tests -v

# Start REST server on :8080
python3 -m docflow.server
```

## Example Request

```bash
curl -X POST http://localhost:8080/v1/ingest \
  -H "Content-Type: application/json" \
  -d '{"batch_id":"sprint-01","records":[{"id":"doc-1","text":"Sample corpus entry for evaluation.","split":"val"}]}'
```
