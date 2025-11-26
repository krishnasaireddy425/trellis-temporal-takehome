"""Tests for order and shipping workflows."""
import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from temporalio.client import Client
from datetime import timedelta
import asyncio

from workflows.order_workflow import OrderWorkflow
from workflows.shipping_workflow import ShippingWorkflow
from activities.order_activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
)
from activities.shipping_activities import (
    prepare_package_activity,
    dispatch_carrier_activity,
)
from database.db import db


@pytest.fixture
async def workflow_environment():
    """Create a test workflow environment."""
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env


@pytest.fixture(autouse=True)
async def setup_database():
    """Setup database connection for tests."""
    await db.connect()
    yield
    await db.close()


@pytest.mark.asyncio
async def test_successful_order_flow(workflow_environment):
    """Test complete order flow from start to shipping."""
    # Create worker with all workflows and activities
    async with Worker(
        workflow_environment.client,
        task_queue="order-task-queue",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        async with Worker(
            workflow_environment.client,
            task_queue="shipping-task-queue",
            workflows=[ShippingWorkflow],
            activities=[
                prepare_package_activity,
                dispatch_carrier_activity,
            ],
        ):
            # Start workflow
            handle = await workflow_environment.client.start_workflow(
                OrderWorkflow.run,
                args=["test-order-001", "test-payment-001"],
                id="test-order-001",
                task_queue="order-task-queue",
            )
            
            # Wait a bit for workflow to reach approval step
            await asyncio.sleep(0.5)
            
            # Send approval signal
            await handle.signal(OrderWorkflow.approve_review)
            
            # Wait for completion (with timeout)
            result = await asyncio.wait_for(handle.result(), timeout=20)
            
            assert result == "COMPLETED"
            
            # Query final status
            status = await handle.query(OrderWorkflow.get_status)
            assert status["current_step"] == "completed"
            assert status["is_approved"] is True


@pytest.mark.asyncio
async def test_order_cancellation(workflow_environment):
    """Test order cancellation before payment."""
    async with Worker(
        workflow_environment.client,
        task_queue="order-task-queue",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        # Start workflow
        handle = await workflow_environment.client.start_workflow(
            OrderWorkflow.run,
            args=["test-order-002", "test-payment-002"],
            id="test-order-002",
            task_queue="order-task-queue",
        )
        
        # Wait a bit
        await asyncio.sleep(0.5)
        
        # Send cancellation signal
        await handle.signal(OrderWorkflow.cancel_order)
        
        # Wait for completion
        result = await asyncio.wait_for(handle.result(), timeout=15)
        
        assert result == "CANCELLED"


@pytest.mark.asyncio
async def test_address_update(workflow_environment):
    """Test address update signal."""
    async with Worker(
        workflow_environment.client,
        task_queue="order-task-queue",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        async with Worker(
            workflow_environment.client,
            task_queue="shipping-task-queue",
            workflows=[ShippingWorkflow],
            activities=[
                prepare_package_activity,
                dispatch_carrier_activity,
            ],
        ):
            # Start workflow
            handle = await workflow_environment.client.start_workflow(
                OrderWorkflow.run,
                args=["test-order-003", "test-payment-003"],
                id="test-order-003",
                task_queue="order-task-queue",
            )
            
            # Wait a bit
            await asyncio.sleep(0.5)
            
            # Update address
            new_address = {"address": "456 New St, New City, 54321"}
            await handle.signal(OrderWorkflow.update_address, new_address)
            
            # Approve
            await handle.signal(OrderWorkflow.approve_review)
            
            # Wait for completion
            result = await asyncio.wait_for(handle.result(), timeout=20)
            
            assert result == "COMPLETED"
            
            # Verify address was updated
            status = await handle.query(OrderWorkflow.get_status)
            assert status["order_details"].get("address") == new_address


@pytest.mark.asyncio
async def test_workflow_query(workflow_environment):
    """Test workflow status query."""
    async with Worker(
        workflow_environment.client,
        task_queue="order-task-queue",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        # Start workflow
        handle = await workflow_environment.client.start_workflow(
            OrderWorkflow.run,
            args=["test-order-004", "test-payment-004"],
            id="test-order-004",
            task_queue="order-task-queue",
        )
        
        # Wait for it to reach awaiting approval
        await asyncio.sleep(0.5)
        
        # Query status
        status = await handle.query(OrderWorkflow.get_status)
        
        assert status["order_id"] == "test-order-004"
        assert status["payment_id"] == "test-payment-004"
        assert status["current_step"] in ["receiving_order", "validating_order", "awaiting_approval"]
        
        # Cancel to clean up
        await handle.signal(OrderWorkflow.cancel_order)
        await asyncio.wait_for(handle.result(), timeout=15)


@pytest.mark.asyncio
async def test_shipping_workflow_isolation(workflow_environment):
    """Test that shipping workflow runs on separate task queue."""
    # Only start shipping worker, not order worker
    async with Worker(
        workflow_environment.client,
        task_queue="shipping-task-queue",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
        ],
    ):
        # Start shipping workflow directly
        order_data = {
            "order_id": "test-order-005",
            "items": [{"sku": "TEST", "qty": 1}],
        }
        
        handle = await workflow_environment.client.start_workflow(
            ShippingWorkflow.run,
            order_data,
            id="test-shipping-005",
            task_queue="shipping-task-queue",
        )
        
        # Wait for completion
        result = await asyncio.wait_for(handle.result(), timeout=15)
        
        assert "Shipped" in result
        
        # Query shipping status
        status = await handle.query(ShippingWorkflow.get_shipping_status)
        assert status["order_id"] == "test-order-005"
        assert status["package_status"] == "Package ready"
