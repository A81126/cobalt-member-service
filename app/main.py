
import os
import re
import json
import uuid
import logging
import hashlib

from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Depends, Header, HTTPException, Query
from fastapi.responses import HTMLResponse

from sqlalchemy import (
    create_engine, Column, String, Integer, Boolean, DateTime,
    Text, ForeignKey, UniqueConstraint, Index, text, inspect
)
from sqlalchemy.orm import declarative_base, sessionmaker, Session


# ---------------------------------------------------------
# DATABASE
# ---------------------------------------------------------

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./cobalt.db")

if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace(
        "postgres://", "postgresql+psycopg://", 1
    )
elif DATABASE_URL.startswith("postgresql://"):
    DATABASE_URL = DATABASE_URL.replace(
        "postgresql://", "postgresql+psycopg://", 1
    )

engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False}
    if DATABASE_URL.startswith("sqlite") else {},
    pool_pre_ping=True,
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)

Base = declarative_base()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)

log = logging.getLogger("cobalt")


# ---------------------------------------------------------
# DATABASE MODELS
# ---------------------------------------------------------

class Member(Base):
    __tablename__ = "members"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    tenant_id = Column(String, nullable=False, index=True)

    first_name = Column(String)
    last_name = Column(String)
    sex = Column(String)
    birth_year = Column(Integer)

    preferred_language = Column(String)
    language_flag = Column(String)
    phone = Column(String)
    care_manager = Column(String, index=True)

    risk_level = Column(String)
    open_gaps = Column(Text, default="[]")

    last_contact_at = Column(String)
    last_contact_outcome = Column(String)

    outreach_opt_out = Column(Boolean, nullable=False, default=False)
    opt_out_known = Column(Boolean, nullable=False, default=False)

    enrollment_status = Column(String)
    merged_into = Column(String, nullable=True, index=True)

    v2_record_version = Column(Integer, nullable=True)
    consent_updated_at = Column(String, nullable=True)

    created_at = Column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
    )
    updated_at = Column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
    )


class SourceRecord(Base):
    __tablename__ = "source_records"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String, nullable=False)
    source = Column(String, nullable=False)
    source_key = Column(String, nullable=False)

    member_id = Column(String, ForeignKey("members.id"), nullable=False)

    payload = Column(Text, nullable=False)
    payload_hash = Column(String, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "source",
            "source_key",
            name="uq_source_identity",
        ),
    )


class Identity(Base):
    __tablename__ = "identities"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String, nullable=False)
    source = Column(String, nullable=False, default="quillon")
    member_key = Column(String, nullable=False)

    member_id = Column(String, ForeignKey("members.id"), nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "source",
            "member_key",
            name="uq_tenant_source_member_key",
        ),
    )


class ClaimRecord(Base):
    __tablename__ = "claim_records"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String, nullable=False)
    member_key = Column(String, nullable=False)

    code = Column(String, nullable=False)
    service_date = Column(String)
    received_date = Column(String)

    payload = Column(Text, nullable=False)
    fingerprint = Column(String, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "fingerprint",
            name="uq_tenant_claim_fingerprint",
        ),
    )


class Lineage(Base):
    __tablename__ = "field_lineage"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String, nullable=False)
    member_id = Column(String, nullable=False, index=True)

    field_name = Column(String, nullable=False)
    source = Column(String, nullable=False)
    source_key = Column(String, nullable=False)
    value = Column(Text)


class Review(Base):
    __tablename__ = "duplicate_reviews"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String, nullable=False)
    member_key = Column(String, nullable=False)

    candidate_id = Column(String, nullable=False)
    confidence = Column(Integer, nullable=False)
    status = Column(String, default="pending")


class IngestRun(Base):
    __tablename__ = "ingest_runs"

    id = Column(
        String,
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )

    tenant_id = Column(String, nullable=False)
    source = Column(String, nullable=False)
    status = Column(String, nullable=False)

    received = Column(Integer, default=0)
    inserted = Column(Integer, default=0)
    updated = Column(Integer, default=0)
    rejected = Column(Integer, default=0)

    started_at = Column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
    )
    finished_at = Column(DateTime)


Index(
    "ix_member_tenant_caremanager",
    Member.tenant_id,
    Member.care_manager,
)

Index(
    "ix_member_tenant_status",
    Member.tenant_id,
    Member.enrollment_status,
)

Base.metadata.create_all(engine)


# ---------------------------------------------------------
# DATABASE MIGRATION
# ---------------------------------------------------------

def ensure_member_columns():
    existing = {
        column["name"]
        for column in inspect(engine).get_columns("members")
    }

    migrations = {
        "v2_record_version": "INTEGER",
        "consent_updated_at": "VARCHAR",
    }

    with engine.begin() as connection:
        for column, sql_type in migrations.items():
            if column not in existing:
                connection.execute(
                    text(
                        f"ALTER TABLE members "
                        f"ADD COLUMN {column} {sql_type}"
                    )
                )


ensure_member_columns()


# ---------------------------------------------------------
# FASTAPI
# ---------------------------------------------------------

app = FastAPI(
    title="Cobalt Springs Member Ingest & Merge API",
    version="2.0.0",
    description=(
        "Tenant-isolated golden member records, "
        "v1/v2 ingestion and outreach prioritization."
    ),
)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ---------------------------------------------------------
# TENANT AUTHENTICATION
# ---------------------------------------------------------

def tenant_scope(
    x_tenant_id: Optional[str] = Header(default=None),
    authorization: Optional[str] = Header(default=None),
):
    try:
        token_map = json.loads(
            os.getenv(
                "TENANT_TOKENS",
                '{"demo-token":"cobalt-demo","other-token":"other"}',
            )
        )
    except Exception:
        raise HTTPException(500, "Tenant auth configuration invalid")

    token = (
        authorization.removeprefix("Bearer ").strip()
        if authorization and authorization.startswith("Bearer ")
        else None
    )

    tenant = token_map.get(token)

    if not tenant:
        raise HTTPException(401, "Valid tenant bearer token required")

    if x_tenant_id and x_tenant_id != tenant:
        raise HTTPException(
            403,
            "Tenant context does not match credential",
        )

    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", tenant):
        raise HTTPException(500, "Invalid tenant auth mapping")

    return tenant


# ---------------------------------------------------------
# NORMALIZATION AND IDENTITY MATCHING
# ---------------------------------------------------------

def norm_name(value):
    return re.sub(r"[^a-z]", "", (value or "").casefold())


def norm_phone(value):
    return re.sub(r"\D", "", value or "")[-10:]


def optout(value):
    value = str(value or "").strip().casefold()

    if value in {"yes", "y", "true", "1"}:
        return True, True

    if value in {"no", "n", "false", "0"}:
        return False, True

    return False, False


def language(value):
    value = (value or "").strip().lower()

    if value.startswith("es"):
        return "es"

    if value.startswith("en"):
        return "en"

    return value or "und"


NICKNAMES = {
    "bob": "robert",
    "bobby": "robert",
    "rob": "robert",
    "bill": "william",
    "billy": "william",
    "will": "william",
    "liz": "elizabeth",
    "beth": "elizabeth",
    "lizzy": "elizabeth",
    "mike": "michael",
    "mikey": "michael",
    "jim": "james",
    "jimmy": "james",
    "tony": "anthony",
    "maggie": "margaret",
    "peggy": "margaret",
    "kate": "katherine",
    "kathy": "katherine",
    "pat": "patricia",
    "rick": "richard",
    "dick": "richard",
    "joey": "joseph",
    "joe": "joseph",
    "dan": "daniel",
    "danny": "daniel",
    "andy": "andrew",
    "alex": "alexander",
}


def canonical_first(value):
    name = norm_name(value)
    return NICKNAMES.get(name, name)


def match_score(a, b):
    if not norm_phone(a.get("phone")):
        return 0

    if norm_phone(a.get("phone")) != norm_phone(b.get("phone")):
        return 0

    if (a.get("last_name") or "").strip().casefold() != (
        b.get("last_name") or ""
    ).strip().casefold():
        return 0

    if a.get("birth_year") != b.get("birth_year"):
        return 0

    first_a = canonical_first(a.get("first_name"))
    first_b = canonical_first(b.get("first_name"))

    similarity = SequenceMatcher(
        None,
        first_a,
        first_b,
    ).ratio()

    return 98 if first_a == first_b or similarity >= 0.78 else 85


def resolve(db, tenant, member_id):
    member = db.query(Member).filter_by(
        id=member_id,
        tenant_id=tenant,
    ).first()

    seen = set()

    while member and member.merged_into and member.id not in seen:
        seen.add(member.id)

        member = db.query(Member).filter_by(
            id=member.merged_into,
            tenant_id=tenant,
        ).first()

    return member


def merge_into(db, tenant, source_member, target):
    if source_member.id == target.id:
        return target

    db.query(Identity).filter_by(
        tenant_id=tenant,
        member_id=source_member.id,
    ).update({"member_id": target.id})

    db.query(SourceRecord).filter_by(
        tenant_id=tenant,
        member_id=source_member.id,
    ).update({"member_id": target.id})

    source_member.merged_into = target.id

    return target


def apply_consent(member, raw_value):
    """
    Restrictive consent wins.

    Once opted out/revoked, a later grant or unknown value
    cannot restore contact permission.
    """

    opted_out, known = optout(raw_value)

    if opted_out:
        member.outreach_opt_out = True
        member.opt_out_known = True

    elif known and not member.outreach_opt_out:
        member.outreach_opt_out = False
        member.opt_out_known = True

    # Unknown consent never changes existing consent.


# ---------------------------------------------------------
# V1 INGESTION
# ---------------------------------------------------------

def ingest_rows(db, tenant, source, rows):
    run = IngestRun(
        tenant_id=tenant,
        source=source,
        status="running",
        received=len(rows),
    )

    db.add(run)
    db.flush()

    inserted = 0
    updated = 0
    rejected = 0

    for raw in rows:
        try:
            with db.begin_nested():
                key = str(raw["member_key"]).strip()

                if not key:
                    raise ValueError("Missing member key")

                payload = json.dumps(
                    raw,
                    sort_keys=True,
                    ensure_ascii=False,
                )

                old = db.query(SourceRecord).filter_by(
                    tenant_id=tenant,
                    source=source,
                    source_key=key,
                ).first()

                if old:
                    if old.payload == payload:
                        continue

                    old.payload = payload
                    old.payload_hash = hashlib.sha256(
                        payload.encode()
                    ).hexdigest()

                    member = resolve(db, tenant, old.member_id)
                    updated += 1

                else:
                    identity = db.query(Identity).filter_by(
                        tenant_id=tenant,
                        source=source,
                        member_key=key,
                    ).first()

                    if identity:
                        member = resolve(db, tenant, identity.member_id)
                    else:
                        candidates = db.query(Member).filter_by(
                            tenant_id=tenant,
                            merged_into=None,
                        ).all()

                        scored = sorted(
                            (
                                (
                                    match_score(
                                        raw,
                                        {
                                            "first_name": m.first_name,
                                            "last_name": m.last_name,
                                            "birth_year": m.birth_year,
                                            "phone": m.phone,
                                        },
                                    ),
                                    m,
                                )
                                for m in candidates
                            ),
                            key=lambda item: item[0],
                            reverse=True,
                        )

                        best, candidate = (
                            scored[0] if scored else (0, None)
                        )

                        if best >= 95:
                            member = candidate
                        else:
                            member = Member(tenant_id=tenant)
                            db.add(member)
                            db.flush()

                            if best >= 80 and candidate:
                                db.add(Review(
                                    tenant_id=tenant,
                                    member_key=key,
                                    candidate_id=candidate.id,
                                    confidence=best,
                                ))

                    db.add(SourceRecord(
                        tenant_id=tenant,
                        source=source,
                        source_key=key,
                        member_id=member.id,
                        payload=payload,
                        payload_hash=hashlib.sha256(
                            payload.encode()
                        ).hexdigest(),
                    ))

                    inserted += 1

                if not member:
                    raise ValueError("Unresolved member")

                # Once v2 has been applied, v1 cannot overwrite
                # ordinary fields.
                if member.v2_record_version is None:
                    fields = [
                        "first_name",
                        "last_name",
                        "sex",
                        "birth_year",
                        "preferred_language",
                        "phone",
                        "care_manager",
                        "risk_level",
                        "last_contact_at",
                        "last_contact_outcome",
                        "enrollment_status",
                    ]

                    for field in fields:
                        value = raw.get(field)

                        if value is not None and value != "":
                            setattr(member, field, value)

                            db.add(Lineage(
                                tenant_id=tenant,
                                member_id=member.id,
                                field_name=field,
                                source=source,
                                source_key=key,
                                value=str(value),
                            ))

                    member.language_flag = language(
                        raw.get("preferred_language")
                    )

                    gaps = raw.get("open_gaps") or []
                    member.open_gaps = json.dumps(
                        list(dict.fromkeys(gaps))
                    )

                # Consent is always evaluated, even when v2
                # owns the ordinary fields.
                apply_consent(
                    member,
                    raw.get("outreach_opt_out"),
                )

                identity = db.query(Identity).filter_by(
                    tenant_id=tenant,
                    source=source,
                    member_key=key,
                ).first()

                if identity:
                    identity.member_id = member.id
                else:
                    db.add(Identity(
                        tenant_id=tenant,
                        source=source,
                        member_key=key,
                        member_id=member.id,
                    ))

                member.updated_at = datetime.now(timezone.utc)

        except Exception:
            rejected += 1

            log.warning(
                "ingest_row_rejected tenant=%s source=%s reason=validation_error",
                tenant,
                source,
            )

    run.inserted = inserted
    run.updated = updated
    run.rejected = rejected

    run.status = (
        "completed"
        if rejected == 0
        else "completed_with_rejects"
    )

    run.finished_at = datetime.now(timezone.utc)

    db.commit()

    log.info(
        "ingest_complete tenant=%s source=%s received=%d inserted=%d updated=%d rejected=%d",
        tenant,
        source,
        run.received,
        inserted,
        updated,
        rejected,
    )

    return run


# ---------------------------------------------------------
# V2 NORMALIZER
# ---------------------------------------------------------

def normalize_v2(raw):
    consent = raw.get("consent") or {}
    name = raw.get("name") or {}
    contact = raw.get("contact") or {}
    assignment = raw.get("assignment") or {}
    risk = raw.get("risk") or {}
    last_contact = raw.get("last_contact") or {}
    enrollment = raw.get("enrollment") or {}

    outreach = str(
        consent.get("outreach") or ""
    ).strip().lower()

    if outreach == "revoked":
        opt_out_value = "yes"
    elif outreach == "granted":
        opt_out_value = "no"
    else:
        opt_out_value = ""

    return {
        "member_key": str(raw["member_id"]).strip(),
        "record_version": int(raw["record_version"]),

        "first_name": name.get("given"),
        "last_name": name.get("family"),
        "sex": raw.get("sex"),
        "birth_year": raw.get("birth_year"),

        "preferred_language": raw.get("language_pref"),
        "phone": contact.get("phone"),
        "care_manager": assignment.get("care_manager"),

        "risk_level": risk.get("tier_label"),
        "open_gaps": raw.get("open_gaps") or [],

        "last_contact_at": last_contact.get("at"),
        "last_contact_outcome": last_contact.get("outcome"),

        "outreach_opt_out": opt_out_value,
        "consent_updated_at": consent.get("updated_at"),

        "enrollment_status": (
            str(enrollment.get("status") or "").strip().lower()
            or None
        ),
    }


# ---------------------------------------------------------
# V2 INGESTION
# ---------------------------------------------------------

def ingest_v2_rows(db, tenant, rows):
    run = IngestRun(
        tenant_id=tenant,
        source="quillon_v2",
        status="running",
        received=len(rows),
    )

    db.add(run)
    db.flush()

    inserted = 0
    updated = 0
    rejected = 0

    for raw in rows:
        try:
            with db.begin_nested():
                data = normalize_v2(raw)

                key = data["member_key"]
                version = data["record_version"]

                if not key or version < 1:
                    raise ValueError("Invalid v2 member identity/version")

                payload = json.dumps(
                    raw,
                    sort_keys=True,
                    ensure_ascii=False,
                )

                old = db.query(SourceRecord).filter_by(
                    tenant_id=tenant,
                    source="quillon_v2",
                    source_key=key,
                ).first()

                if old:
                    old_payload = json.loads(old.payload)
                    old_version = int(
                        old_payload.get("record_version", 0)
                    )

                    # Same version or older version: no-op.
                    if version <= old_version:
                        continue

                    member = resolve(db, tenant, old.member_id)

                    old.payload = payload
                    old.payload_hash = hashlib.sha256(
                        payload.encode()
                    ).hexdigest()

                    updated += 1

                else:
                    # First try exact v1 source identity.
                    v1_identity = db.query(Identity).filter_by(
                        tenant_id=tenant,
                        source="quillon",
                        member_key=key,
                    ).first()

                    if v1_identity:
                        member = resolve(
                            db,
                            tenant,
                            v1_identity.member_id,
                        )

                    else:
                        # Otherwise use the existing conservative matcher.
                        candidates = db.query(Member).filter_by(
                            tenant_id=tenant,
                            merged_into=None,
                        ).all()

                        scored = sorted(
                            (
                                (
                                    match_score(
                                        data,
                                        {
                                            "first_name": m.first_name,
                                            "last_name": m.last_name,
                                            "birth_year": m.birth_year,
                                            "phone": m.phone,
                                        },
                                    ),
                                    m,
                                )
                                for m in candidates
                            ),
                            key=lambda item: item[0],
                            reverse=True,
                        )

                        best, candidate = (
                            scored[0] if scored else (0, None)
                        )

                        if best >= 95:
                            member = candidate
                        else:
                            member = Member(tenant_id=tenant)
                            db.add(member)
                            db.flush()

                            if best >= 80 and candidate:
                                db.add(Review(
                                    tenant_id=tenant,
                                    member_key=key,
                                    candidate_id=candidate.id,
                                    confidence=best,
                                ))

                    if not member:
                        raise ValueError("Unable to resolve v2 member")

                    db.add(SourceRecord(
                        tenant_id=tenant,
                        source="quillon_v2",
                        source_key=key,
                        member_id=member.id,
                        payload=payload,
                        payload_hash=hashlib.sha256(
                            payload.encode()
                        ).hexdigest(),
                    ))

                    inserted += 1

                if not member:
                    raise ValueError("Unresolved v2 member")

                current_version = member.v2_record_version or 0

                # Do not allow older v2 versions to overwrite newer ones.
                if version <= current_version:
                    continue

                # v2 is authoritative for every ordinary field.
                # Null and empty values intentionally clear old values.
                fields = [
                    "first_name",
                    "last_name",
                    "sex",
                    "birth_year",
                    "preferred_language",
                    "phone",
                    "care_manager",
                    "risk_level",
                    "last_contact_at",
                    "last_contact_outcome",
                    "enrollment_status",
                ]

                for field in fields:
                    value = data[field]
                    setattr(member, field, value)

                    db.add(Lineage(
                        tenant_id=tenant,
                        member_id=member.id,
                        field_name=field,
                        source="quillon_v2",
                        source_key=key,
                        value=(
                            json.dumps(value, ensure_ascii=False)
                            if value is not None
                            else None
                        ),
                    ))

                gaps = data["open_gaps"]

                member.open_gaps = json.dumps(
                    list(dict.fromkeys(gaps))
                )

                member.language_flag = language(
                    data["preferred_language"]
                )

                member.v2_record_version = version

                if data["consent_updated_at"]:
                    member.consent_updated_at = (
                        data["consent_updated_at"]
                    )

                # Consent precedence is independent of field precedence.
                apply_consent(
                    member,
                    data["outreach_opt_out"],
                )

                identity = db.query(Identity).filter_by(
                    tenant_id=tenant,
                    source="quillon_v2",
                    member_key=key,
                ).first()

                if identity:
                    identity.member_id = member.id
                else:
                    db.add(Identity(
                        tenant_id=tenant,
                        source="quillon_v2",
                        member_key=key,
                        member_id=member.id,
                    ))

                member.updated_at = datetime.now(timezone.utc)

        except Exception:
            rejected += 1

            log.warning(
                "v2_ingest_row_rejected tenant=%s reason=validation_error",
                tenant,
            )

    run.inserted = inserted
    run.updated = updated
    run.rejected = rejected

    run.status = (
        "completed"
        if rejected == 0
        else "completed_with_rejects"
    )

    run.finished_at = datetime.now(timezone.utc)

    db.commit()

    log.info(
        "v2_ingest_complete tenant=%s received=%d inserted=%d updated=%d rejected=%d",
        tenant,
        run.received,
        inserted,
        updated,
        rejected,
    )

    return run


# ---------------------------------------------------------
# HEALTH
# ---------------------------------------------------------

@app.get("/healthz")
def health():
    return {"status": "ok"}


@app.get("/readyz")
def ready(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
    except Exception:
        raise HTTPException(503, "database unavailable")

    return {
        "status": "ready",
        "database": "reachable",
    }


# ---------------------------------------------------------
# V1 INGEST ENDPOINTS
# ---------------------------------------------------------

@app.post("/v1/admin/ingest")
def ingest(
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    source = payload.get("source", "quillon")
    rows = payload.get("records")

    if not isinstance(rows, list):
        raise HTTPException(422, "records must be an array")

    run = ingest_rows(db, tenant, source, rows)

    return {
        "run_id": run.id,
        "status": run.status,
        "received": run.received,
        "inserted": run.inserted,
        "updated": run.updated,
        "rejected": run.rejected,
    }


@app.post("/v1/admin/ingest/sample")
def ingest_sample(
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    path = (
        Path(__file__).resolve().parent.parent
        / "data"
        / "members_page_1.json"
    )

    if not path.exists():
        raise HTTPException(404, "sample export not installed")

    rows = json.loads(path.read_text())["data"]

    run = ingest_rows(db, tenant, "quillon", rows)

    return {
        "run_id": run.id,
        "status": run.status,
        "received": run.received,
        "inserted": run.inserted,
        "updated": run.updated,
        "rejected": run.rejected,
        "snapshot_date": "2026-12-11",
    }


# ---------------------------------------------------------
# V2 INGEST ENDPOINT
# ---------------------------------------------------------

@app.post("/v2/admin/ingest")
def ingest_v2(
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    if os.getenv("V2_INGEST_ENABLED", "false").lower() != "true":
        raise HTTPException(404, "v2 ingestion is disabled")

    if payload.get("schema") not in (None, "v2"):
        raise HTTPException(422, "Expected v2 schema")

    rows = payload.get("records")

    if not isinstance(rows, list):
        raise HTTPException(422, "records must be an array")

    run = ingest_v2_rows(db, tenant, rows)

    return {
        "run_id": run.id,
        "status": run.status,
        "received": run.received,
        "inserted": run.inserted,
        "updated": run.updated,
        "rejected": run.rejected,
    }


# ---------------------------------------------------------
# MEMBER RESPONSE
# ---------------------------------------------------------

def member_out(member):
    return {
        "golden_id": member.id,
        "first_name": member.first_name,
        "last_name": member.last_name,
        "sex": member.sex,
        "birth_year": member.birth_year,
        "preferred_language": member.preferred_language,
        "language_flag": member.language_flag,
        "phone": member.phone,
        "care_manager": member.care_manager,
        "risk_level": member.risk_level,
        "open_gaps": json.loads(member.open_gaps or "[]"),
        "last_contact_at": member.last_contact_at,
        "last_contact_outcome": member.last_contact_outcome,
        "outreach_opt_out": member.outreach_opt_out,
        "opt_out_known": member.opt_out_known,
        "enrollment_status": member.enrollment_status,
    }


# ---------------------------------------------------------
# MEMBER RESOLUTION AND LOOKUP
# ---------------------------------------------------------


@app.post("/v1/members/resolve")
def resolve_member(
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    member_key = str(payload.get("member_key", "")).strip()
    source = str(payload.get("source", "quillon"))

    if not member_key:
        raise HTTPException(422, "member_key is required")

    identity = db.query(Identity).filter_by(
        tenant_id=tenant,
        source=source,
        member_key=member_key,
    ).first()

    # Backward-compatible fallback for v2 records
    if not identity and source == "quillon":
        identity = db.query(Identity).filter_by(
            tenant_id=tenant,
            source="quillon_v2",
            member_key=member_key,
        ).first()

    if not identity:
        raise HTTPException(404, "member not found")

    member = resolve(db, tenant, identity.member_id)

    if not member:
        raise HTTPException(404, "member not found")

    return member_out(member)



# ---------------------------------------------------------
# CLAIMS INGESTION
# ---------------------------------------------------------

@app.post("/v1/admin/claims/ingest")
def ingest_claims(
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    rows = payload.get("records")

    if not isinstance(rows, list):
        raise HTTPException(422, "records must be an array")

    inserted = 0
    duplicates = 0
    unmatched = 0

    for row in rows:
        try:
            with db.begin_nested():
                key = str(row["member_key"])
                code = str(row["code"])

                service = str(row.get("service_date") or "")
                received = str(row.get("received_date") or "")

                canonical = json.dumps(row, sort_keys=True)

                fingerprint = hashlib.sha256(
                    canonical.encode()
                ).hexdigest()

                existing = db.query(ClaimRecord).filter_by(
                    tenant_id=tenant,
                    fingerprint=fingerprint,
                ).first()

                if existing:
                    duplicates += 1
                    continue

                db.add(ClaimRecord(
                    tenant_id=tenant,
                    member_key=key,
                    code=code,
                    service_date=service,
                    received_date=received,
                    payload=canonical,
                    fingerprint=fingerprint,
                ))

                inserted += 1

                if not db.query(Identity).filter_by(
                    tenant_id=tenant,
                    source="quillon",
                    member_key=key,
                ).first():
                    unmatched += 1

        except Exception:
            log.warning(
                "claim_rejected tenant=%s reason=validation_error",
                tenant,
            )

    db.commit()

    return {
        "received": len(rows),
        "inserted": inserted,
        "duplicates": duplicates,
        "unmatched_member_keys": unmatched,
        "care_gaps_recalculated": False,
    }


# ---------------------------------------------------------
# MEMBER SEARCH
# ---------------------------------------------------------

@app.get("/v1/members")
def search_members(
    care_manager: Optional[str] = None,
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    query = db.query(Member).filter_by(
        tenant_id=tenant,
        merged_into=None,
    )

    if care_manager:
        query = query.filter(
            Member.care_manager == care_manager
        )

    rows = query.order_by(
        Member.last_name,
        Member.first_name,
    ).offset(offset).limit(limit).all()

    return {
        "count": len(rows),
        "offset": offset,
        "limit": limit,
        "data": [member_out(member) for member in rows],
    }


@app.post("/v1/members/search")
def search_members_body(
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    query_text = str(payload.get("q", "")).strip()

    if not query_text:
        raise HTTPException(422, "q is required")

    limit = max(1, min(int(payload.get("limit", 100)), 500))

    query = db.query(Member).filter_by(
        tenant_id=tenant,
        merged_into=None,
    )

    query = query.filter(
        (Member.first_name.ilike(f"%{query_text}%"))
        | (Member.last_name.ilike(f"%{query_text}%"))
    )

    rows = query.order_by(
        Member.last_name,
        Member.first_name,
    ).limit(limit).all()

    return {
        "count": len(rows),
        "data": [member_out(member) for member in rows],
    }


# ---------------------------------------------------------
# PRIORITY OUTREACH
# ---------------------------------------------------------

RISK = {
    "Very High": 50,
    "High": 40,
    "Moderate": 25,
    "Low": 10,
}


@app.get("/v1/care-managers/{care_manager}/priority")
def priority(
    care_manager: str,
    limit: int = Query(100, ge=1, le=500),
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    rows = db.query(Member).filter_by(
        tenant_id=tenant,
        care_manager=care_manager,
        merged_into=None,
        enrollment_status="active",
    ).all()

    output = []

    for member in rows:
        gaps = json.loads(member.open_gaps or "[]")

        if not gaps:
            continue

        if member.outreach_opt_out or not member.opt_out_known:
            continue

        score = RISK.get(member.risk_level, 0) + len(gaps) * 15

        if not member.last_contact_at:
            score += 12
        elif member.last_contact_outcome == "reached":
            score -= 15
        elif member.last_contact_outcome == "wrong_number":
            score -= 8

        output.append((score, member))

    output.sort(
        key=lambda item: (
            -item[0],
            item[1].last_contact_at or "",
        )
    )

    return {
        "care_manager": care_manager,
        "count": min(len(output), limit),
        "timezone": "America/Chicago",
        "data": [
            dict(member_out(member), priority_score=score)
            for score, member in output[:limit]
        ],
    }


# ---------------------------------------------------------
# ADMIN STATUS
# ---------------------------------------------------------

@app.get("/v1/admin/status")
def admin_status(
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    members = db.query(Member).filter_by(
        tenant_id=tenant,
        merged_into=None,
    ).count()

    identities = db.query(Identity).filter_by(
        tenant_id=tenant,
    ).count()

    pending = db.query(Review).filter_by(
        tenant_id=tenant,
        status="pending",
    ).count()

    runs = db.query(IngestRun).filter_by(
        tenant_id=tenant,
    ).order_by(
        IngestRun.started_at.desc()
    ).limit(20).all()

    return {
        "tenant": tenant,
        "golden_records": members,
        "member_keys": identities,
        "pending_reviews": pending,
        "ingest_runs": [
            {
                "id": run.id,
                "source": run.source,
                "status": run.status,
                "received": run.received,
                "inserted": run.inserted,
                "updated": run.updated,
                "rejected": run.rejected,
                "started_at": (
                    run.started_at.isoformat()
                    if run.started_at else None
                ),
            }
            for run in runs
        ],
    }


# ---------------------------------------------------------
# DUPLICATE REVIEWS
# ---------------------------------------------------------

@app.get("/v1/admin/reviews")
def reviews(
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    rows = db.query(Review).filter_by(
        tenant_id=tenant,
        status="pending",
    ).all()

    return {
        "count": len(rows),
        "data": [
            {
                "review_id": row.id,
                "confidence": row.confidence,
                "status": row.status,
            }
            for row in rows
        ],
    }


@app.post("/v1/admin/reviews/{review_id}/decision")
def review_decision(
    review_id: int,
    payload: dict,
    tenant: str = Depends(tenant_scope),
    db: Session = Depends(get_db),
):
    review = db.query(Review).filter_by(
        id=review_id,
        tenant_id=tenant,
        status="pending",
    ).first()

    if not review:
        raise HTTPException(404, "review not found")

    decision = payload.get("decision")

    if decision not in {"merge", "keep_separate"}:
        raise HTTPException(
            422,
            "decision must be merge or keep_separate",
        )

    if decision == "merge":
        identity = db.query(Identity).filter_by(
            tenant_id=tenant,
            source="quillon",
            member_key=review.member_key,
        ).first()

        target = resolve(
            db,
            tenant,
            review.candidate_id,
        )

        source_member = (
            resolve(db, tenant, identity.member_id)
            if identity else None
        )

        if source_member and target:
            merge_into(
                db,
                tenant,
                source_member,
                target,
            )

    review.status = decision
    db.commit()

    return {
        "review_id": review.id,
        "status": review.status,
    }


# ---------------------------------------------------------
# SIMPLE ADMIN PAGE
# ---------------------------------------------------------

@app.get("/admin", response_class=HTMLResponse)
def admin_view():
    return """
    <!doctype html>
    <html>
    <head>
        <title>Cobalt Admin</title>
        <style>
            body {
                font: 16px system-ui;
                max-width: 850px;
                margin: 40px auto;
                padding: 0 18px;
                color: #182230;
            }
            input { padding: 8px; margin: 4px; }
            button { padding: 9px 14px; }
        </style>
    </head>
    <body>
        <h1>Cobalt Springs · Ingest status</h1>
        <p>Provide tenant and bearer token to view counts.</p>

        <input id="t" value="cobalt-demo" placeholder="Tenant">
        <input id="b" placeholder="Bearer token" type="password">

        <button onclick="load()">Refresh status</button>

        <pre id="out">No data loaded.</pre>

        <script>
            async function load() {
                const r = await fetch('/v1/admin/status', {
                    headers: {
                        'X-Tenant-ID': document.querySelector('#t').value,
                        'Authorization':
                            'Bearer ' + document.querySelector('#b').value
                    }
                });

                document.querySelector('#out').textContent =
                    JSON.stringify(await r.json(), null, 2);
            }
        </script>
    </body>
    </html>
    """
