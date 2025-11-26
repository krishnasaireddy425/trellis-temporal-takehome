"""Order-related activities."""
from temporalio import activity
from typing import Dict, Any
import logging

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from database.db import db
from functions.business_logic import (
    order_received,
    order_validated,
    payment_charged,
)

logger = logging.getLogger(__name__)


@activity.defn(name="receive_order")
async def receive_order_activity(order_id: str) -> Dict[str, Any]:
    """
    Receive order activity.
    
    Args:
        order_id: Order identifier
    
    Returns:
        Order details
    """
    activity.logger.info(f"Receiving order: {order_id}")
    
    try:
        order = await order_received(order_id, db)
        
        activity.logger.info(f"Order received successfully: {order_id}")
        return order
        
    except Exception as e:
        activity.logger.error(f"Error receiving order {order_id}: {e}")
        raise


@activity.defn(name="validate_order")
async def validate_order_activity(order: Dict[str, Any]) -> bool:
    """
    Validate order activity.
    
    Args:
        order: Order details
    
    Returns:
        True if valid, raises exception otherwise
    """
    order_id = order.get("order_id")
    activity.logger.info(f"Validating order: {order_id}")
    
    try:
        is_valid = await order_validated(order, db)
        
        if not is_valid:
            raise ValueError(f"Order validation failed for {order_id}")
        
        activity.logger.info(f"Order validated successfully: {order_id}")
        return True
        
    except Exception as e:
        activity.logger.error(f"Error validating order {order_id}: {e}")
        raise


@activity.defn(name="charge_payment")
async def charge_payment_activity(order: Dict[str, Any], payment_id: str) -> Dict[str, Any]:
    """
    Charge payment activity (idempotent).
    
    Args:
        order: Order details
        payment_id: Unique payment identifier for idempotency
    
    Returns:
        Payment result
    """
    order_id = order.get("order_id")
    activity.logger.info(
        f"Charging payment for order {order_id} with payment_id: {payment_id}"
    )
    
    try:
        payment_result = await payment_charged(order, payment_id, db)
        
        activity.logger.info(
            f"Payment charged successfully for order {order_id}: {payment_result}"
        )
        return payment_result
        
    except Exception as e:
        activity.logger.error(
            f"Error charging payment for order {order_id}: {e}"
        )
        raise
