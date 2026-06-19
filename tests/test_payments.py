import pytest, datetime
from decimal import Decimal


@pytest.mark.asyncio
async def test_simulate_payment_success(client, admin_token, loan_account):
    r = await client.post(
        "/api/v1/payments/simulate",
        json={
            "transaction_id": "TXN-TEST-001",
            "loan_id": "LOAN-TEST-001",
            "amount": 10000.00,
            "payment_mode": "upi",
            "payment_date": "2025-01-01",
        },
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert r.status_code == 202


@pytest.mark.asyncio
async def test_duplicate_payment_skipped(client, admin_token, loan_account):
    payload = {
        "transaction_id": "TXN-DUPE-001",
        "loan_id": "LOAN-TEST-001",
        "amount": 10000.00,
        "payment_mode": "nach",
        "payment_date": "2025-01-01",
    }
    headers = {"Authorization": f"Bearer {admin_token}"}
    r1 = await client.post("/api/v1/payments/simulate", json=payload, headers=headers)
    assert r1.status_code == 202

    # Second request with same transaction_id -- should be silently deduplicated
    r2 = await client.post("/api/v1/payments/simulate", json=payload, headers=headers)
    assert r2.status_code == 202

    # Verifying that only one event recorded
    list_r = await client.get(
        "/api/v1/payments/?loan_id=LOAN-TEST-001",
        headers=headers,
    )
    events = [e for e in list_r.json()["items"] if e["transaction_id"] == "TXN-DUPE-001"]
    assert len(events) == 1


@pytest.mark.asyncio
async def test_list_payments_requires_auth(client):
    r = await client.get("/api/v1/payments/")
    assert r.status_code == 403


@pytest.mark.asyncio
async def test_get_loan_account(client, admin_token, loan_account):
    r = await client.get(
        f"/api/v1/payments/loan/LOAN-TEST-001/account",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert r.status_code == 200
    data = r.json()
    assert data["loan_id"] == "LOAN-TEST-001"
    assert data["outstanding_balance"] is not None


@pytest.mark.asyncio
async def test_health(client):
    r = await client.get("/health/")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

