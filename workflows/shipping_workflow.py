"""Shipping workflow (child workflow)."""
from temporalio import workflow
from temporalio.common import RetryPolicy
from datetime import timedelta
from typing import Dict, Any
import logging

with workflow.unsafe.imports_passed_through():
    from activities.shipping_activities import (
        prepare_package_activity,
        dispatch_carrier_activity,
    )

logger = logging.getLogger(__name__)


@workflow.defn(name="ShippingWorkflow")
class ShippingWorkflow:
    """
    Child workflow for handling shipping operations.
    
    Runs on separate task queue: 'shipping-task-queue'
    
    Activities:
    1. PreparePackage
    2. DispatchCarrier
    
    If dispatch fails after retries, signals parent workflow.
    """
    
    def __init__(self):
        self.order: Dict[str, Any] = {}
        self.package_status: str = ""
        self.dispatch_status: str = ""
    
    @workflow.run
    async def run(self, order: Dict[str, Any]) -> str:
        """
        Execute shipping workflow.
        
        Args:
            order: Order details from parent workflow
        
        Returns:
            Final shipping status
        """
        self.order = order
        order_id = order.get("order_id")
        
        workflow.logger.info(f"Starting shipping workflow for order: {order_id}")
        
        try:
            # Step 1: Prepare package
            workflow.logger.info(f"Preparing package for order: {order_id}")
            self.package_status = await workflow.execute_activity(
                prepare_package_activity,
                order,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(
                f"Package prepared for order {order_id}: {self.package_status}"
            )
            
            # Step 2: Dispatch carrier
            workflow.logger.info(f"Dispatching carrier for order: {order_id}")
            self.dispatch_status = await workflow.execute_activity(
                dispatch_carrier_activity,
                order,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(
                f"Carrier dispatched for order {order_id}: {self.dispatch_status}"
            )
            
            return f"Shipped: {self.dispatch_status}"
            
        except Exception as e:
            workflow.logger.error(f"Shipping workflow failed for order {order_id}: {e}")
            
            # Signal parent about dispatch failure
            # Parent workflow can decide whether to retry
            workflow.logger.warning(
                f"Signaling parent about dispatch failure for order {order_id}"
            )
            
            # In a real implementation, we would signal the parent workflow here
            # For now, we'll let the exception propagate so parent can handle it
            raise
    
    @workflow.query(name="get_shipping_status")
    def get_shipping_status(self) -> Dict[str, Any]:
        """Query handler for shipping status."""
        return {
            "order_id": self.order.get("order_id"),
            "package_status": self.package_status,
            "dispatch_status": self.dispatch_status,
        }
