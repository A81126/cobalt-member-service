
from fastapi.testclient import TestClient
from urllib.parse import quote

from app.main import app, Base, engine

client = TestClient(app)

H = {
    "Authorization": "Bearer demo-token",
    "X-Tenant-ID": "cobalt-demo",
}

OTHER = {
    "Authorization": "Bearer other-token",
    "X-Tenant-ID": "other",
}

CARE_MANAGER = "Engström K."


def setup_function():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)


def ingest_v1(records, source="quillon"):
    return client.post(
        "/v1/admin/ingest",
        headers=H,
        json={"source": source, "records": records},
    )


def ingest_v2(records):
    return client.post(
        "/v2/admin/ingest",
        headers=H,
        json={"source": "quillon_v2", "records": records},
    )


def resolve(member_key):
    response = client.post(
        "/v1/members/resolve",
        headers=H,
        json={"member_key": member_key},
    )
    assert response.status_code == 200, response.text
    return response.json()


def v1_member(member_key, **overrides):
    record = {
        "member_key": member_key,
        "first_name": "Ana",
        "last_name": "Lopez",
        "birth_year": 1950,
        "phone": "6155550100",
        "preferred_language": "en",
        "care_manager": CARE_MANAGER,
        "risk_level": "High",
        "open_gaps": ["GSD"],
        "outreach_opt_out": "N",
        "enrollment_status": "active",
    }
    record.update(overrides)
    return record


def v2_member(member_id, version=1, **overrides):
    record = {
        "member_id": member_id,
        "record_version": version,
        "exported_at": "2026-12-18T10:00:00Z",
        "name": {
            "given": "Ana",
            "family": "Lopez",
        },
        "sex": "F",
        "birth_year": 1950,
        "language_pref": "en",
        "contact": {
            "phone": "+16155550100",
        },
        "assignment": {
            "care_manager": CARE_MANAGER,
        },
        "risk": {
            "tier_label": "High",
        },
        "open_gaps": ["GSD"],
        "last_contact": {
            "at": "2026-11-20T10:00:00Z",
            "outcome": "Reached",
        },
        "consent": {
            "outreach": "granted",
            "updated_at": "2026-12-18T09:00:00Z",
        },
        "enrollment": {
            "status": "ACTIVE",
        },
    }
    record.update(overrides)
    return record


# --------------------------------------------------
# Existing Stage 2 tests
# --------------------------------------------------

def test_ingest_replay_is_idempotent():
    rows = [
        v1_member(
            "SYN-M-1",
            first_name="Ana",
            last_name="Lopez",
            preferred_language="es",
        )
    ]

    a = ingest_v1(rows)
    b = ingest_v1(rows)

    assert a.status_code == 200, a.text
    assert b.status_code == 200, b.text

    assert a.json()["inserted"] == 1
    assert b.json()["inserted"] == 0

    resolve("SYN-M-1")

    status = client.get("/v1/admin/status", headers=H)
    assert status.status_code == 200
    assert status.json()["golden_records"] == 1


def test_priority_excludes_optouts_and_unknown():
    rows = [
        v1_member("A", first_name="Ana"),
        v1_member(
            "B",
            first_name="Bea",
            last_name="Smith",
            phone="6155550101",
            risk_level="Very High",
            open_gaps=["GSD", "CBP"],
            outreach_opt_out="yes",
        ),
        v1_member(
            "C",
            first_name="Cal",
            last_name="Jones",
            phone="6155550102",
            risk_level="Very High",
            open_gaps=["GSD"],
            outreach_opt_out="",
        ),
    ]

    response = ingest_v1(rows)
    assert response.status_code == 200, response.text

    url = f"/v1/care-managers/{quote(CARE_MANAGER, safe='')}/priority"
    result = client.get(url, headers=H)

    assert result.status_code == 200, result.text
    assert result.json()["count"] == 1


def test_tenant_isolation():
    response = ingest_v1([
        v1_member("SYN-M-X", first_name="A", last_name="B")
    ])

    assert response.status_code == 200, response.text

    assert client.post(
        "/v1/members/resolve",
        headers=OTHER,
        json={"member_key": "SYN-M-X"},
    ).status_code == 404

    mismatched = {
        "Authorization": "Bearer demo-token",
        "X-Tenant-ID": "other",
    }

    assert client.get(
        "/v1/admin/status",
        headers=mismatched,
    ).status_code == 403


def test_claims_are_idempotent_and_do_not_recalculate_gaps():
    member = v1_member("CLAIM-M")

    response = ingest_v1([member])
    assert response.status_code == 200, response.text

    claim = {
        "member_key": "CLAIM-M",
        "code": "A1C-LAB",
        "service_date": "2026-11-04",
        "received_date": "2026-12-09",
    }

    a = client.post(
        "/v1/admin/claims/ingest",
        headers=H,
        json={"records": [claim]},
    )

    b = client.post(
        "/v1/admin/claims/ingest",
        headers=H,
        json={"records": [claim]},
    )

    assert a.status_code == 200, a.text
    assert b.status_code == 200, b.text
    assert a.json()["inserted"] == 1
    assert b.json()["duplicates"] == 1
    assert b.json()["care_gaps_recalculated"] is False

    assert resolve("CLAIM-M")["open_gaps"] == ["GSD"]


def test_nickname_match_merges_and_preserves_both_keys():
    rows = [
        v1_member(
            "OLD-KEY",
            first_name="Robert",
            last_name="Smith",
            phone="6155550199",
        ),
        v1_member(
            "NEW-KEY",
            first_name="Bob",
            last_name="Smith",
            phone="(615) 555-0199",
        ),
    ]

    response = ingest_v1(rows)
    assert response.status_code == 200, response.text
    assert response.json()["inserted"] == 2

    a = resolve("OLD-KEY")
    b = resolve("NEW-KEY")

    assert a["golden_id"] == b["golden_id"]

    status = client.get("/v1/admin/status", headers=H)
    assert status.json()["golden_records"] == 1


# --------------------------------------------------
# Stage 3: v2 ingestion tests
# --------------------------------------------------

def test_v2_ingest_creates_member():
    response = ingest_v2([
        v2_member("V2-M-1", version=1)
    ])

    assert response.status_code == 200, response.text

    member = resolve("V2-M-1")

    assert member["first_name"] == "Ana"
    assert member["last_name"] == "Lopez"
    assert member["risk_level"] == "High"
    assert member["open_gaps"] == ["GSD"]


def test_v2_replay_is_idempotent():
    record = v2_member("V2-REPLAY-1", version=1)

    first = ingest_v2([record])
    second = ingest_v2([record])

    assert first.status_code == 200, first.text
    assert second.status_code == 200, second.text

    assert first.json()["inserted"] == 1
    assert second.json()["inserted"] == 0

    status = client.get("/v1/admin/status", headers=H)
    assert status.json()["golden_records"] == 1


def test_v2_fields_override_v1_fields():
    first = ingest_v1([
        v1_member(
            "OVERLAP-1",
            first_name="OldName",
            last_name="OldSurname",
            risk_level="Moderate",
            open_gaps=["CBP"],
        )
    ])

    assert first.status_code == 200, first.text

    second = ingest_v2([
        v2_member(
            "OVERLAP-1",
            version=1,
            name={
                "given": "NewName",
                "family": "NewSurname",
            },
            risk={
                "tier_label": "Very High",
            },
            open_gaps=["GSD", "BCS-E"],
        )
    ])

    assert second.status_code == 200, second.text

    member = resolve("OVERLAP-1")

    assert member["first_name"] == "NewName"
    assert member["last_name"] == "NewSurname"
    assert member["risk_level"] == "Very High"
    assert member["open_gaps"] == ["GSD", "BCS-E"]


def test_older_v2_version_cannot_overwrite_newer_version():
    newer = v2_member(
        "VERSION-1",
        version=3,
        name={"given": "Latest", "family": "Member"},
        risk={"tier_label": "Very High"},
        open_gaps=["GSD"],
    )

    older = v2_member(
        "VERSION-1",
        version=2,
        name={"given": "Old", "family": "Member"},
        risk={"tier_label": "Moderate"},
        open_gaps=["CBP"],
    )

    first = ingest_v2([newer])
    second = ingest_v2([older])

    assert first.status_code == 200, first.text
    assert second.status_code == 200, second.text

    member = resolve("VERSION-1")

    assert member["first_name"] == "Latest"
    assert member["risk_level"] == "Very High"
    assert member["open_gaps"] == ["GSD"]


def test_v1_optout_cannot_be_cleared_by_v2_granted_consent():
    first = ingest_v1([
        v1_member(
            "CONSENT-1",
            outreach_opt_out="yes",
        )
    ])

    assert first.status_code == 200, first.text

    second = ingest_v2([
        v2_member(
            "CONSENT-1",
            version=1,
            consent={
                "outreach": "granted",
                "updated_at": "2026-12-18T10:00:00Z",
            },
        )
    ])

    assert second.status_code == 200, second.text

    url = f"/v1/care-managers/{quote(CARE_MANAGER, safe='')}/priority"
    result = client.get(url, headers=H)

    assert result.status_code == 200, result.text

    member = resolve("CONSENT-1")
    assert member["outreach_opt_out"] is True

    returned_ids = [
        item["golden_id"] for item in result.json()["data"]
    ]

    assert member["golden_id"] not in returned_ids


def test_v2_optout_cannot_be_cleared_by_later_v1_granted_consent():
    first = ingest_v2([
        v2_member(
            "CONSENT-2",
            version=1,
            consent={
                "outreach": "revoked",
                "updated_at": "2026-12-18T09:00:00Z",
            },
        )
    ])

    assert first.status_code == 200, first.text

    second = ingest_v1([
        v1_member(
            "CONSENT-2",
            outreach_opt_out="N",
        )
    ])

    assert second.status_code == 200, second.text

    member = resolve("CONSENT-2")
    assert member["outreach_opt_out"] is True


def test_missing_v2_consent_does_not_clear_existing_optout():
    first = ingest_v1([
        v1_member(
            "CONSENT-3",
            outreach_opt_out="yes",
        )
    ])

    assert first.status_code == 200, first.text

    record = v2_member("CONSENT-3", version=1)
    record.pop("consent")

    second = ingest_v2([record])

    assert second.status_code == 200, second.text

    member = resolve("CONSENT-3")
    assert member["outreach_opt_out"] is True


def test_v2_deceased_member_is_not_active():
    response = ingest_v2([
        v2_member(
            "DECEASED-1",
            version=1,
            enrollment={"status": "DECEASED"},
        )
    ])

    assert response.status_code == 200, response.text

    member = resolve("DECEASED-1")
    assert member["enrollment_status"] == "deceased"
