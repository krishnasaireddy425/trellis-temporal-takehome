"""Shipping-related activities."""
from temporalio import activity
from typing import Dict, Any
import logging

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from database.db import db
from functions.business_logic import (
    package_prepared,
    carrier_dispatched,
)

logger = logging.getLogger(__name__)


@activity.defn(name="prepare_package")
async def prepare_package_activity(order: Dict[str, Any]) -> str:
    """
    Prepare package activity.
    
    Args:
        order: Order details
    
    Returns:
        Package status
    """
    order_id = order.get("order_id")
    activity.logger.info(f"Preparing package for order: {order_id}")
    
    try:
        status = await package_prepared(order, db)
        
        activity.logger.info(
            f"Package prepared successfully for order {order_id}: {status}"
        )
        return status
        
    except Exception as e:
        activity.logger.error(f"Error preparing package for order {order_id}: {e}")
        raise


@activity.defn(name="dispatch_carrier")
async def dispatch_carrier_activity(order: Dict[str, Any]) -> str:
    """
    Dispatch carrier activity.
    
    Args:
        order: Order details
    
    Returns:
        Dispatch status
    """
    order_id = order.get("order_id")
    activity.logger.info(f"Dispatching carrier for order: {order_id}")
    
    try:
        status = await carrier_dispatched(order, db)
        
        activity.logger.info(
            f"Carrier dispatched successfully for order {order_id}: {status}"
        )
        return status
        
    except Exception as e:
        activity.logger.error(f"Error dispatching carrier for order {order_id}: {e}")
        raise
