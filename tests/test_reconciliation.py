import pytest, io, datetime


SAMPLE_CSV = """transaction_id,loan_id,settled_amount,gateway_fee,net_amount
TXN-RECON-001,LOAN-TEST-001,10000.00,18.00,9982.00
TXN-RECON-002,LOAN-TEST-001,10000.00,18.00,9982.00
"""

SETTLEMENT_DATE = "2025-01-01"


@pytest.mark.asyncio
async def test_run_reconciliation(client, admin_token, loan_account):
    # First simulate both payments so they exist in our records
    headers = {"Authorization": f"Bearer {admin_token}"}
    for txn_id in ["TXN-RECON-001", "TXN-RECON-002"]:
        await client.post(
            "/api/v1/payments/simulate",
            json={
                "transaction_id": txn_id,
                "loan_id": "LOAN-TEST-001",
                "amount": 10000.00,
                "payment_mode": "upi",
                "payment_date": SETTLEMENT_DATE,
            },
            headers=headers
        )

    # Now running reconciliation
    r = await client.post(
        f"/api/v1/reconciliation/run?settlement_date={SETTLEMENT_DATE}",
        files={"file": ("settlement.csv", io.BytesIO(SAMPLE_CSV.encode()), "text/csv")},
        headers=headers,
    )
    assert r.status_code == 200
    data = r.json()
    assert data["settlement_date"] == SETTLEMENT_DATE
    assert data["total_settlement_rows"] == 2
    assert isinstance(data["matched"], int)
    assert isinstance(data["exceptions_raised"], int)


@pytest.mark.asyncio
async def test_list_exceptions(client, admin_token):
    r = await client.get(
        "/api/v1/exceptions/",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert r.status_code == 200
    assert isinstance(r.json(), list)


@pytest.mark.asyncio
async def test_sla_summary(client, admin_token):
    r = await client.get(
        "/api/v1/exceptions/summary/sla",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert r.status_code == 200
    data = r.json()
    assert "total_open" in data
    assert "sla_breached" in data

    