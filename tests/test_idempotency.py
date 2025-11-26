"""Tests for payment idempotency."""
import pytest
from database.db import db
from functions.business_logic import payment_charged


@pytest.fixture(autouse=True)
async def setup_database():
    """Setup database connection and clean up test data."""
    await db.connect()
    
    # Clean up any test data
    await db.execute("DELETE FROM payments WHERE payment_id LIKE 'test-payment-%'")
    await db.execute("DELETE FROM orders WHERE id LIKE 'test-order-%'")
    
    yield
    
    # Cleanup after tests
    await db.execute("DELETE FROM payments WHERE payment_id LIKE 'test-payment-%'")
    await db.execute("DELETE FROM orders WHERE id LIKE 'test-order-%'")
    await db.close()


@pytest.mark.asyncio
async def test_payment_idempotency_single_insert():
    """Test that a payment can be inserted once."""
    # Insert test order first
    await db.insert_order(
        "test-order-101",
        [{"sku": "TEST", "qty": 2, "price": 50.0}],
    )
    
    # Create order object
    order = {
        "order_id": "test-order-101",
        "items": [{"sku": "TEST", "qty": 2, "price": 50.0}],
    }
    
    # First payment should succeed
    result = await payment_charged(order, "test-payment-101", db)
    
    assert result["status"] == "charged"
    assert result["amount"] == 100.0
    assert result["payment_id"] == "test-payment-101"
    
    # Verify in database
    payment = await db.get_payment("test-payment-101")
    assert payment is not None
    assert payment["order_id"] == "test-order-101"
    assert payment["amount"] == 100.0


@pytest.mark.asyncio
async def test_payment_idempotency_duplicate_insert():
    """Test that duplicate payment_id is handled idempotently."""
    # Insert test order first
    await db.insert_order(
        "test-order-102",
        [{"sku": "TEST", "qty": 1, "price": 25.0}],
    )
    
    order = {
        "order_id": "test-order-102",
        "items": [{"sku": "TEST", "qty": 1, "price": 25.0}],
    }
    
    # First payment
    result1 = await payment_charged(order, "test-payment-102", db)
    assert result1["status"] == "charged"
    
    # Second payment with SAME payment_id (should be idempotent)
    result2 = await payment_charged(order, "test-payment-102", db)
    assert result2["status"] == "charged"
    assert result2["payment_id"] == "test-payment-102"
    
    # Verify only ONE payment record exists
    payment_count = await db.fetchval(
        "SELECT COUNT(*) FROM payments WHERE payment_id = $1",
        "test-payment-102"
    )
    assert payment_count == 1
    
    # Verify the amount is correct (not doubled)
    payment = await db.get_payment("test-payment-102")
    assert payment["amount"] == 25.0


@pytest.mark.asyncio
async def test_payment_idempotency_concurrent():
    """Test concurrent payment attempts with same payment_id."""
    import asyncio
    
    # Insert test order
    await db.insert_order(
        "test-order-103",
        [{"sku": "TEST", "qty": 3, "price": 10.0}],
    )
    
    order = {
        "order_id": "test-order-103",
        "items": [{"sku": "TEST", "qty": 3, "price": 10.0}],
    }
    
    # Attempt 3 concurrent payments with same payment_id
    payment_id = "test-payment-103"
    
    results = await asyncio.gather(
        payment_charged(order, payment_id, db),
        payment_charged(order, payment_id, db),
        payment_charged(order, payment_id, db),
        return_exceptions=True,
    )
    
    # All should succeed (idempotency)
    for result in results:
        if not isinstance(result, Exception):
            assert result["status"] == "charged"
            assert result["payment_id"] == payment_id
    
    # Verify only ONE payment record
    payment_count = await db.fetchval(
        "SELECT COUNT(*) FROM payments WHERE payment_id = $1",
        payment_id
    )
    assert payment_count == 1
    
    # Verify correct amount (not tripled)
    payment = await db.get_payment(payment_id)
    assert payment["amount"] == 30.0


@pytest.mark.asyncio
async def test_different_payment_ids_allowed():
    """Test that different payment_ids for same order are allowed."""
    # Insert test order
    await db.insert_order(
        "test-order-104",
        [{"sku": "TEST", "qty": 1, "price": 15.0}],
    )
    
    order = {
        "order_id": "test-order-104",
        "items": [{"sku": "TEST", "qty": 1, "price": 15.0}],
    }
    
    # Two different payment IDs
    result1 = await payment_charged(order, "test-payment-104a", db)
    result2 = await payment_charged(order, "test-payment-104b", db)
    
    assert result1["payment_id"] == "test-payment-104a"
    assert result2["payment_id"] == "test-payment-104b"
    
    # Both should exist
    payment1 = await db.get_payment("test-payment-104a")
    payment2 = await db.get_payment("test-payment-104b")
    
    assert payment1 is not None
    assert payment2 is not None
    assert payment1["order_id"] == "test-order-104"
    assert payment2["order_id"] == "test-order-104"


@pytest.mark.asyncio
async def test_payment_idempotency_with_retry_simulation():
    """Simulate activity retry scenario."""
    # Insert test order
    await db.insert_order(
        "test-order-105",
        [{"sku": "TEST", "qty": 2, "price": 20.0}],
    )
    
    order = {
        "order_id": "test-order-105",
        "items": [{"sku": "TEST", "qty": 2, "price": 20.0}],
    }
    
    payment_id = "test-payment-105"
    
    # Simulate 5 retries (as per activity retry policy)
    for attempt in range(5):
        result = await payment_charged(order, payment_id, db)
        assert result["status"] == "charged"
        assert result["payment_id"] == payment_id
    
    # Verify only ONE payment
    payment_count = await db.fetchval(
        "SELECT COUNT(*) FROM payments WHERE payment_id = $1",
        payment_id
    )
    assert payment_count == 1
    
    # Verify correct amount (not multiplied by 5)
    payment = await db.get_payment(payment_id)
    assert payment["amount"] == 40.0
