"""Order workflow (parent workflow)."""
from temporalio import workflow
from temporalio.common import RetryPolicy
from datetime import timedelta
from typing import Dict, Any
import asyncio
import logging

with workflow.unsafe.imports_passed_through():
    from activities.order_activities import (
        receive_order_activity,
        validate_order_activity,
        charge_payment_activity,
    )
    from workflows.shipping_workflow import ShippingWorkflow

logger = logging.getLogger(__name__)


@workflow.defn(name="OrderWorkflow")
class OrderWorkflow:
    """
    Parent workflow for order lifecycle.
    
    Flow:
    1. ReceiveOrder
    2. ValidateOrder
    3. Wait for manual approval (signal)
    4. ChargePayment (idempotent)
    5. Start ShippingWorkflow (child, separate task queue)
    
    Signals:
    - approve_review: Approve manual review to proceed to payment
    - cancel_order: Cancel order before shipment
    - update_address: Update shipping address
    
    Constraint: Must complete within 15 seconds
    """
    
    def __init__(self):
        self.order: Dict[str, Any] = {}
        self.payment_id: str = ""
        self.is_approved: bool = False
        self.is_cancelled: bool = False
        self.current_step: str = "initializing"
        self.address_update: Dict[str, Any] = {}
    
    @workflow.run
    async def run(self, order_id: str, payment_id: str) -> str:
        """
        Execute order workflow.
        
        Args:
            order_id: Unique order identifier
            payment_id: Unique payment identifier (for idempotency)
        
        Returns:
            Final order status
        """
        self.payment_id = payment_id
        
        workflow.logger.info(
            f"Starting order workflow: {order_id} with payment: {payment_id}"
        )
        
        try:
            # Step 1: Receive order
            self.current_step = "receiving_order"
            workflow.logger.info(f"Step 1: Receiving order {order_id}")
            
            self.order = await workflow.execute_activity(
                receive_order_activity,
                order_id,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(f"Order {order_id} received: {self.order}")
            
            # Step 2: Validate order
            self.current_step = "validating_order"
            workflow.logger.info(f"Step 2: Validating order {order_id}")
            
            is_valid = await workflow.execute_activity(
                validate_order_activity,
                self.order,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            
            if not is_valid:
                raise ValueError("Order validation failed")
            
            workflow.logger.info(f"Order {order_id} validated successfully")
            
            # Step 3: Wait for manual approval (with timeout)
            self.current_step = "awaiting_approval"
            workflow.logger.info(
                f"Step 3: Waiting for manual approval for order {order_id}"
            )
            
            # Wait for approval signal (max 10 seconds to stay under 15s total)
            await workflow.wait_condition(
                lambda: self.is_approved or self.is_cancelled, timeout=10
            )
            
            if self.is_cancelled:
                workflow.logger.info(f"Order {order_id} cancelled by user")
                return "CANCELLED"
            
            if not self.is_approved:
                workflow.logger.warning(
                    f"Order {order_id} not approved within timeout, auto-approving"
                )
                # Auto-approve if no signal received (for demo purposes)
                self.is_approved = True
            
            workflow.logger.info(f"Order {order_id} approved, proceeding to payment")
            
            # Check for cancellation before payment
            if self.is_cancelled:
                workflow.logger.info(f"Order {order_id} cancelled before payment")
                return "CANCELLED"
            
            # Apply any address updates before proceeding
            if self.address_update:
                workflow.logger.info(
                    f"Applying address update for order {order_id}: {self.address_update}"
                )
                self.order["address"] = self.address_update
            
            # Step 4: Charge payment (idempotent)
            self.current_step = "charging_payment"
            workflow.logger.info(f"Step 4: Charging payment for order {order_id}")
            
            payment_result = await workflow.execute_activity(
                charge_payment_activity,
                args=[self.order, self.payment_id],
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(
                f"Payment charged for order {order_id}: {payment_result}"
            )
            
            # Cannot cancel after payment
            if self.is_cancelled:
                workflow.logger.warning(
                    f"Order {order_id} cancellation attempted after payment - not allowed"
                )
                # In production, this would trigger a refund workflow
            
            # Step 5: Start shipping workflow (child, separate task queue)
            self.current_step = "shipping"
            workflow.logger.info(
                f"Step 5: Starting shipping workflow for order {order_id}"
            )
            
            shipping_result = await workflow.execute_child_workflow(
                ShippingWorkflow.run,
                self.order,
                id=f"shipping-{order_id}",
                task_queue="shipping-task-queue",
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=3,  # Fewer retries for child workflow
                ),
            )
            
            workflow.logger.info(
                f"Shipping completed for order {order_id}: {shipping_result}"
            )
            
            self.current_step = "completed"
            workflow.logger.info(f"Order workflow completed for {order_id}")
            
            return "COMPLETED"
            
        except Exception as e:
            self.current_step = "failed"
            workflow.logger.error(f"Order workflow failed for {order_id}: {e}")
            raise
    
    @workflow.signal(name="approve_review")
    def approve_review(self) -> None:
        """Signal handler: Approve manual review."""
        workflow.logger.info(f"Received approval signal for order {self.order.get('order_id')}")
        self.is_approved = True
    
    @workflow.signal(name="cancel_order")
    def cancel_order(self) -> None:
        """Signal handler: Cancel order (before shipment)."""
        workflow.logger.info(f"Received cancellation signal for order {self.order.get('order_id')}")
        if self.current_step in ["receiving_order", "validating_order", "awaiting_approval"]:
            self.is_cancelled = True
            workflow.logger.info(f"Order {self.order.get('order_id')} marked for cancellation")
        else:
            workflow.logger.warning(
                f"Cannot cancel order {self.order.get('order_id')} at step {self.current_step}"
            )
    
    @workflow.signal(name="update_address")
    def update_address(self, address: Dict[str, Any]) -> None:
        """Signal handler: Update shipping address."""
        workflow.logger.info(
            f"Received address update for order {self.order.get('order_id')}: {address}"
        )
        self.address_update = address
    
    @workflow.query(name="get_status")
    def get_status(self) -> Dict[str, Any]:
        """Query handler: Get current workflow status."""
        return {
            "order_id": self.order.get("order_id"),
            "payment_id": self.payment_id,
            "current_step": self.current_step,
            "is_approved": self.is_approved,
            "is_cancelled": self.is_cancelled,
            "order_details": self.order,
        }
