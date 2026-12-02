# Contract fixtures

Real NDJSON captures from `POST /v1/meta/export/query` MUST be run through
`sanitize.py` before being committed. Do NOT commit an unsanitized capture.

`tests/contract/test_pipeline_replay.py` drives `pipeline.run` with a
`ReplayClient` that reads the sorted `page_*.ndjson` files in each fixture
directory and yields them as sequential pages. This exercises the pipeline's
per-page landing, hashing, classifier, and watermark logic offline. The
production POST client returns a single page per window and has no cursor
pagination; its transport behavior (auth, retries, `Retry-After`, row-limit
pagination, timeouts) is covered by the unit tests in
`tests/unit/test_client.py`, not by these fixtures.

- `happy_multi_page/` — two NDJSON pages (`page_0.ndjson` with two rows,
  `page_1.ndjson` with one row); exercises the happy-path multi-page landing
  and the watermark advance on success.
- `empty_page/` — one page with zero NDJSON lines; success with zero rows and a
  watermark advance.
- `truncated_ndjson/` — one page whose final line is truncated mid-record;
  exercises the malformed-JSON (`other`) classifier and the watermark-held
  behavior on failure.
- `schema_drift_page/` — one page that omits the manifest's `required_fields`;
  exercises the schema-drift classifier and the watermark-held behavior.
