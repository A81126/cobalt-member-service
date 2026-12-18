# Cobalt Springs Member Ingest & Merge Service

FastAPI + PostgreSQL service for tenant-scoped ingestion, member identity resolution, golden records and care-manager outreach prioritization. All bundled data is synthetic.

## Run locally

```bash
cp .env.example .env
docker compose up --build
```

API: `http://localhost:8000` · Swagger: `/docs` · minimal status view: `/admin` · health: `/healthz` · readiness: `/readyz`.

Demo auth maps `Authorization: Bearer change-me` to `cobalt-demo` in Compose. The request tenant header, if supplied, must match the credential mapping. Configure `TENANT_TOKENS` as a JSON object mapping each bearer token to exactly one tenant. **Replace demo credentials before any shared deployment.**

Load the bundled page-one export:

```bash
curl -X POST http://localhost:8000/v1/admin/ingest/sample \
 -H 'Authorization: Bearer change-me' -H 'X-Tenant-ID: cobalt-demo'
```

Or ingest any export via `POST /v1/admin/ingest` with `{"source":"quillon","records":[...]}`. Replaying identical `(tenant, source, member_key, payload)` records is a no-op. Changed payloads update the existing source identity.

## Key endpoints

- `POST /v1/members/resolve` with a JSON body containing `member_key` — historical source-key lookup, never a URL/query string.
- `GET /v1/members/{golden_id}` — lookup by opaque golden ID.
- `GET /v1/members?care_manager=Engström%20K.` — filter/search.
- `GET /v1/care-managers/Engström%20K./priority` — prioritized actionable outreach list.
- `POST /v1/admin/ingest` — ingest a member batch.
- `POST /v1/admin/claims/ingest` — retain claims as evidence; never recalculates gaps.
- `POST /v1/admin/claims/ingest` accepts `{"records":[...]}`; repeated claims are deduplicated by a stable content fingerprint.
- `POST /v1/members/search` — name search in a request body to keep search terms out of URLs.
- `GET /v1/admin/status`, `GET /v1/admin/reviews`, `POST /v1/admin/reviews/{id}/decision` — admin status/review.

## Assumptions and decisions

- PostgreSQL is the selected store: ACID transactions, uniqueness, foreign keys, indexes and JSON-capable extensibility suit identity maps, source lineage and merge history. The prototype uses SQLAlchemy and SQLite by default for zero-friction local tests; Docker Compose runs PostgreSQL.
- Tenant is derived from a credential-to-tenant mapping, not a caller-selected header; every query is tenant-scoped. Production should use signed OIDC/JWT tenant claims, PostgreSQL row-level security, TLS, encrypted backups and secret management. Demo bearer tokens are not production authentication.
- Exact member-key replay is idempotent. Original source payloads and per-field lineage are retained. A field-level survivorship policy is represented by latest non-empty incoming value in this single-source quickstart; multi-source production policy must configure per-field source rank and event timestamps.
- Identity matching only proposes a merge when normalized phone, exact last name and birth year agree; known nickname equivalence or first-name similarity >=0.78 yields 98 confidence (auto merge); any remaining collision on the full phone/surname/birth-year block is flagged for review at 85. No block collision means no match. This is conservative and needs labeled-data calibration; no broad probabilistic merge is attempted.
- `outreach_opt_out` accepts yes/y/true/1 and no/n/false/0. Unknown/blank is fail-closed and excluded from actionable outreach. Only active members with open Quillon gaps are listed. Care gaps are never recomputed from claims.
- Language is normalized to `es`, `en`, other ISO-like value, or `und`. Priority score is risk weight + 15 per open gap + 12 if never contacted; reached/wrong-number outcomes reduce priority.
- Call-list timezone is `America/Chicago`; production scheduler/readiness cutoff is 08:30 Central. This prototype exposes ingest run status but does not schedule the 08:30 job.

## Defects found and handling

- Opt-out values are inconsistent (`N`, `no`, `0`, `Y`, `TRUE`, blank); normalized explicitly, with blank treated as unknown and suppressed.
- Phone values contain punctuation; matching strips non-digits and compares the last 10 digits.
- Language values include `en`, `es`, and `ht`; Spanish routing is normalized without forcing other languages into English.
- The conversation attachment contains the complete page-one JSON (100 records), but only previews/partial snippets for page two, claims and metadata—not their complete raw export bytes. The bundled seed therefore contains page one plus the three claim rows visible in the supplied preview; the complete page-two and claims exports must be uploaded and ingested separately. No missing rows are fabricated.
- The sample's synthetic data includes conflicting demographic attributes; no merge is made on phone alone. Nickname variants such as Bob/Robert are recognized only when phone, surname and birth year also match; uncertain first-name collisions are queued for review.

## Cuts / known limitations

- No UI worklist; only a minimal admin status page.
- No production OIDC integration, RLS DDL, queue, retry/DLQ worker, scheduled 08:30 orchestrator, metrics exporter or full merge audit UI.
- Ingest is synchronous for this time-boxed core path. For large imports, enqueue immutable batch manifests and use bounded workers.
- SQLite is the default for local tests; PostgreSQL is configured in Compose. Production migration management (Alembic), partitioning and load testing remain required.

## Scaling note (≤300 words)

At 5M source rows per tenant, API requests should only create an ingest-run record and immutable object-storage manifest, then enqueue a tenant-scoped job. A queue (SQS, RabbitMQ or Redis Streams) provides durable delivery; workers consume bounded batches, with per-tenant concurrency limits and backpressure when database latency, lock waits or queue age exceed thresholds. Use exponential retry with jitter for transient failures, idempotency keys on `(tenant, source, source_key, source_version)`, and a dead-letter queue for poison records. Bulk-load staging tables with `COPY`, validate/normalize in set-based SQL, then upsert identity/source/member rows in short transactions. Keep tenant ID in every primary/unique key and enforce PostgreSQL RLS in addition to application scoping. Index `(tenant_id, member_key)`, `(tenant_id, care_manager, enrollment_status)` and matching block keys; partition large append-only source/lineage tables by tenant hash or ingestion month after measuring. Cache hot golden lookups only after measuring invalidation needs. Publish a call list only when all expected feeds are complete or explicitly waived; readiness includes feed freshness and reject counts. PostgreSQL gives up some document-store schema flexibility and may require partitioning/operational tuning at this scale, but gives transactional consistency, relational constraints and auditable lineage. Keep raw source JSON in JSONB/object storage while maintaining normalized query columns.

## AI usage note (≤150 words)

ChatGPT was used to help translate the brief into an implementation plan, draft API and database structures, identify data-quality edge cases, and generate an initial test/README scaffold. All synthetic source data was treated as test data only. The matching thresholds, opt-out fail-closed behavior, PostgreSQL choice, tenant boundaries and endpoint behavior were reviewed as explicit engineering assumptions. The generated code must still undergo security review, migration review, integration testing against the complete exports, load testing and deployment-specific configuration before production use. No real patient data was used.

## Tests

```bash
pip install -r requirements.txt
pytest -q
```
