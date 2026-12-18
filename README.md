# Cobalt Springs Member Ingestion & Golden Record Service

A multi-tenant backend service built with **Python, FastAPI, SQLAlchemy, and PostgreSQL** for ingesting member data, resolving identities, maintaining golden records, and prioritizing care-manager outreach.

The service supports multiple upstream data formats, duplicate detection, idempotent ingestion, consent enforcement, and controlled API version migration.

All bundled member and claims data is synthetic and intended for demonstration and testing.

## 1. Project Overview

Healthcare systems often receive member information from multiple exports and upstream platforms. These records may contain inconsistent formats, duplicate identities, incomplete contact information, and conflicting consent values.

The objective of this project is to provide a centralized ingestion and member-resolution service that:

- Ingests member records from external systems.
- Identifies duplicate member identities.
- Maintains a canonical golden member record.
- Preserves source identity and record lineage.
- Enforces tenant-level data isolation.
- Prevents duplicate processing through idempotent ingestion.
- Applies safe consent and outreach eligibility rules.
- Supports migration from the legacy v1 export to the newer v2 format.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Programming language | Python |
| Backend framework | FastAPI |
| ORM | SQLAlchemy |
| Database | PostgreSQL |
| Local testing database | SQLite |
| API documentation | Swagger / OpenAPI |
| Containerization | Docker |
| Development environment | Docker Compose |
| Automated testing | Pytest |
| Deployment | Render |

## 3. System Architecture

The application follows a layered backend architecture.

**Data ingestion layer**

Receives member and claims exports through authenticated API endpoints.

**Normalization layer**

Validates and normalizes incoming fields, including phone numbers, language, consent, and member attributes.

**Identity resolution layer**

Checks source identities and potential duplicate member records using configured matching rules.

**Golden record layer**

Maintains the canonical member record and associates multiple source identities with the same member.

**Business rules layer**

Handles record-version precedence, consent protection, enrollment status, and outreach prioritization.

**Persistence layer**

Uses SQLAlchemy and a relational database to maintain member records, source identities, claims evidence, and review information.

**API layer**

Exposes authenticated endpoints for ingestion, searching, member resolution, claims processing, and administration.

## 4. Core Features

### 4.1 Multi-Tenant Data Isolation

Every request is associated with a tenant derived from the bearer-token configuration.

The service ensures that database queries are scoped to the authenticated tenant.

A caller cannot access another tenant's records simply by changing the tenant header.

For production deployment, the recommended approach is signed OIDC/JWT authentication, PostgreSQL Row-Level Security, TLS, and centralized secret management.

### 4.2 Member Ingestion

The service supports batch ingestion of member records.

Each source record is associated with:

- Tenant identifier
- Source system
- Source member key
- Original payload
- Canonical member record

Repeated ingestion of an identical source record is idempotent.

When the same source identity is received with an updated payload, the existing identity is updated instead of creating an unnecessary duplicate.

### 4.3 Identity Resolution and Golden Records

The identity-resolution process identifies potential duplicate members using multiple attributes.

The matching approach considers:

- Normalized phone number
- Exact last name
- Birth year
- Known nickname equivalence
- First-name similarity

Phone number alone is not sufficient to trigger an automatic merge.

Potential matches are assigned confidence levels according to the configured matching rules. Uncertain matches are flagged for review rather than automatically merged.

Multiple source identities can be associated with one canonical golden member record.

### 4.4 Consent and Outreach Eligibility

Consent handling is designed to prevent accidental contact with members who have opted out.

The service normalizes common consent representations, including:

- Yes / Y / True / 1
- No / N / False / 0
- Blank or unknown values

Unknown or blank consent is treated as fail-closed for outreach eligibility.

Only eligible active members with open care gaps are included in actionable outreach prioritization.

### 4.5 Care Manager Outreach Prioritization

The service provides a prioritized list of actionable members for care managers.

The priority score considers:

- Member risk level
- Number of open care gaps
- Whether the member has previously been contacted
- Previous contact outcomes

The prototype uses a configurable scoring approach rather than recalculating care gaps from claims.

### 4.6 Claims Ingestion

Claims are retained as supporting evidence.

Repeated claims are deduplicated using a stable content fingerprint.

Claims ingestion does not automatically recalculate or overwrite existing care gaps.

This separation helps preserve the original member export as the source of care-gap information.

## 5. Stage 3: V1 to V2 Migration

The upstream member export introduced a new v2 schema while the existing v1 integration needed to remain operational.

To support this transition, the service maintains separate ingestion endpoints:

- `POST /v1/admin/ingest`
- `POST /v2/admin/ingest`

The v2 ingestion process normalizes the new nested fields into the existing canonical member model.

### Record Version Protection

Each v2 member record contains a `record_version`.

The service prevents an older v2 record from overwriting a newer version of the same member.

Repeated processing of the same version is designed to be idempotent.

### Field Authority

During the migration overlap, v2 is authoritative for ordinary member fields.

The service applies the v2 field mapping while preserving the canonical member identity and existing API behavior.

### Sticky Consent Protection

Consent is handled separately from ordinary field precedence.

The most restrictive consent state wins.

For example:

| Existing consent | Incoming consent | Effective result |
|---|---|---|
| Revoked | Granted | Revoked |
| Granted | Revoked | Revoked |
| Revoked | Missing | Revoked |
| Granted | Granted | Granted |

Missing or unknown v2 consent must never clear an existing opt-out.

### Feature Flag and Rollback

V2 ingestion is protected by an environment variable:

`V2_INGEST_ENABLED=true`

When disabled, the v2 ingestion endpoint is unavailable while the existing v1 integration remains available.

This provides a controlled way to disable the new ingestion path if a deployment issue occurs.

## 6. API Endpoints

### Member ingestion

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/admin/ingest` | Ingest v1 member records |
| POST | `/v2/admin/ingest` | Ingest v2 member records |
| POST | `/v1/admin/ingest/sample` | Load bundled sample data |

### Member resolution and search

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/members/resolve` | Resolve a source member key |
| GET | `/v1/members/{golden_id}` | Retrieve a golden member |
| GET | `/v1/members` | Search and filter members |
| POST | `/v1/members/search` | Search members using request-body criteria |

### Claims and outreach

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/admin/claims/ingest` | Ingest claims evidence |
| GET | `/v1/care-managers/{manager}/priority` | Retrieve prioritized outreach members |

### Administration and monitoring

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/v1/admin/status` | Retrieve ingestion status |
| GET | `/v1/admin/reviews` | Retrieve pending reviews |
| POST | `/v1/admin/reviews/{id}/decision` | Submit a review decision |
| GET | `/healthz` | Health check |
| GET | `/readyz` | Readiness check |

Interactive API documentation is available through `/docs`.

## 7. Local Setup

### Prerequisites

- Python 3.11 or compatible version
- Docker Desktop
- Docker Compose
- Git

### Clone the repository

```bash
git clone https://github.com/A81126/cobalt-member-service.git
cd cobalt-member-service
```

### Configure environment variables

```bash
cp .env.example .env
```

Review the environment configuration and replace all demo credentials before using the service outside a local environment.

### Start the application

```bash
docker compose up --build
```

The application will be available at:

- API: http://localhost:8000
- Swagger documentation: http://localhost:8000/docs
- Admin status: http://localhost:8000/admin
- Health check: http://localhost:8000/healthz
- Readiness: http://localhost:8000/readyz

### Load sample data

```bash
curl -X POST http://localhost:8000/v1/admin/ingest/sample \
  -H "Authorization: Bearer change-me" \
  -H "X-Tenant-ID: cobalt-demo"
```

The sample endpoint loads the bundled synthetic member data.

## 8. Authentication Configuration

The local Docker Compose configuration provides a demonstration bearer token.

Example:

```text
Authorization: Bearer change-me
```

The demo token maps to the `cobalt-demo` tenant.

For deployments, configure `TENANT_TOKENS` as a JSON object mapping bearer tokens to their respective tenant identifiers.

Example structure:

```json
{
  "token-for-tenant-a": "tenant-a",
  "token-for-tenant-b": "tenant-b"
}
```

Never commit real credentials or production tokens to the repository.

## 9. Testing

The project uses Pytest for automated testing.

Run the test suite locally:

```bash
python -m pytest -v
```

Enable v2 ingestion before running Stage 3 tests:

```powershell
$env:V2_INGEST_ENABLED = "true"
python -m pytest -v
```

The implemented test suite covers:

- Idempotent member ingestion
- Tenant isolation
- Outreach eligibility
- Claims deduplication
- Duplicate identity resolution
- V2 ingestion
- V2 replay idempotency
- V2 field precedence
- Older record-version protection
- Sticky consent protection
- Missing consent handling
- Deceased member status

**Latest local test result: 13 tests passed.**

## 10. Deployment

The application is containerized and deployed using Render.

**Project repository**

https://github.com/A81126/cobalt-member-service

**Live API**

https://cobalt-member-api.onrender.com

**Swagger documentation**

https://cobalt-member-api.onrender.com/docs

**Health endpoint**

https://cobalt-member-api.onrender.com/healthz

The v2 feature flag must be configured in the deployment environment to enable v2 ingestion.

## 11. Engineering Decisions and Assumptions

- PostgreSQL is the intended deployment database because of its transactional guarantees, relational constraints, indexes, and support for structured and JSON data.
- SQLite is used for lightweight local testing.
- Tenant identity is derived from authentication rather than trusted directly from caller-supplied headers.
- Original source payloads and identity lineage are retained for traceability.
- Automatic identity matching is intentionally conservative.
- Uncertain identity matches are flagged for review.
- Unknown consent is excluded from actionable outreach.
- Claims ingestion does not recalculate care gaps.
- V2 migration is controlled through a feature flag.

## 12. Known Limitations and Future Improvements

The current implementation focuses on the core ingestion and identity-resolution workflow.

Potential production improvements include:

1. Integrating OIDC/JWT-based authentication.
2. Enforcing tenant isolation using PostgreSQL Row-Level Security.
3. Introducing asynchronous batch processing using Celery or a message queue.
4. Adding retry policies and dead-letter queues for failed ingestion jobs.
5. Implementing a scheduled 08:30 America/Chicago outreach workflow.
6. Adding structured logging, metrics, tracing, and alerting.
7. Building a complete merge-audit and administrative review interface.
8. Calibrating identity-matching thresholds against labeled production data.
9. Implementing configurable per-field survivorship policies for multi-source data.

The bundled dataset contains synthetic records. Any incomplete external exports must be supplied separately; missing records are not fabricated.

## 13. Project Summary

This project demonstrates practical backend engineering concepts including:

- REST API design and versioning
- Multi-tenant application architecture
- Data ingestion and normalization
- Identity resolution and golden record management
- Idempotent processing
- Database transactions and persistence
- Consent and data-integrity safeguards
- Automated testing
- Docker-based deployment

The primary engineering objective is to maintain accurate member records while supporting upstream data changes without compromising existing integrations or member consent preferences.
