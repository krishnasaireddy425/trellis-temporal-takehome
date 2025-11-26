"""Business logic functions with simulated failures."""
import asyncio
import random
from typing import Dict, Any
import logging

logger = logging.getLogger(__name__)


async def flaky_call() -> None:
    """
    Either raise an error or sleep long enough to trigger an activity timeout.
    
    This function MUST be called from all business logic functions to simulate
    realistic failure scenarios:
    - 33% chance: Immediate failure (RuntimeError)
    - 33% chance: Timeout (sleeps 300 seconds)
    - 33% chance: Success
    """
    rand_num = random.random()
    if rand_num < 0.33:
        logger.warning("flaky_call: Forcing failure")
        raise RuntimeError("Forced failure for testing")
    
    if rand_num < 0.67:
        logger.warning("flaky_call: Initiating long sleep (will timeout)")
        await asyncio.sleep(300)  # Activity timeout should trigger before this completes


async def order_received(order_id: str, db) -> Dict[str, Any]:
    """
    Receive and persist a new order.
    
    Args:
        order_id: Unique order identifier
        db: Database instance
    
    Returns:
        Order details with items
    """
    await flaky_call()
    
    # Simulate order items
    items = [{"sku": "ABC-123", "name": "Widget", "qty": 2, "price": 29.99}]
    
    # Insert into database
    await db.insert_order(order_id, items)
    
    logger.info(f"Order {order_id} received with {len(items)} items")
    return {"order_id": order_id, "items": items}


async def order_validated(order: Dict[str, Any], db) -> bool:
    """
    Validate order has required items.
    
    Args:
        order: Order dictionary
        db: Database instance
    
    Returns:
        True if valid
    
    Raises:
        ValueError: If order has no items
    """
    await flaky_call()
    
    if not order.get("items"):
        raise ValueError("No items to validate")
    
    # Update order state in database
    await db.update_order_state(order["order_id"], "validated")
    
    logger.info(f"Order {order['order_id']} validated successfully")
    return True


async def payment_charged(
    order: Dict[str, Any], payment_id: str, db
) -> Dict[str, Any]:
    """
    Charge payment for order. Implements idempotency via database constraint.
    
    Args:
        order: Order dictionary
        payment_id: Unique payment identifier (idempotency key)
        db: Database instance
    
    Returns:
        Payment details
    """
    await flaky_call()
    
    # Calculate total amount
    amount = sum(
        item.get("qty", 1) * item.get("price", 0) for item in order.get("items", [])
    )
    
    # Idempotent insert - ON CONFLICT DO NOTHING in database
    # If payment_id already exists, this is a no-op
    inserted = await db.insert_payment(payment_id, order["order_id"], amount)
    
    if inserted:
        logger.info(
            f"Payment {payment_id} charged ${amount:.2f} for order {order['order_id']}"
        )
    else:
        logger.info(
            f"Payment {payment_id} already processed (idempotency), returning existing record"
        )
    
    # Update order state
    await db.update_order_state(order["order_id"], "payment_charged")
    
    return {"status": "charged", "amount": amount, "payment_id": payment_id}


async def order_shipped(order: Dict[str, Any], db) -> str:
    """
    Mark order as shipped.
    
    Args:
        order: Order dictionary
        db: Database instance
    
    Returns:
        Shipping status
    """
    await flaky_call()
    
    await db.update_order_state(order["order_id"], "shipped")
    await db.log_event(order["order_id"], "ORDER_SHIPPED", {})
    
    logger.info(f"Order {order['order_id']} marked as shipped")
    return "Shipped"


async def package_prepared(order: Dict[str, Any], db) -> str:
    """
    Prepare package for shipping.
    
    Args:
        order: Order dictionary
        db: Database instance
    
    Returns:
        Package status
    """
    await flaky_call()
    
    await db.log_event(order["order_id"], "PACKAGE_PREPARED", {})
    
    logger.info(f"Package prepared for order {order['order_id']}")
    return "Package ready"


async def carrier_dispatched(order: Dict[str, Any], db) -> str:
    """
    Dispatch package with carrier.
    
    Args:
        order: Order dictionary
        db: Database instance
    
    Returns:
        Dispatch status
    """
    await flaky_call()
    
    await db.log_event(order["order_id"], "CARRIER_DISPATCHED", {})
    
    logger.info(f"Carrier dispatched for order {order['order_id']}")
    return "Dispatched"
