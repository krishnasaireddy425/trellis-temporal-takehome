"""Demo script to showcase the complete order workflow."""
import asyncio
import sys
import time
from temporalio.client import Client

sys.path.insert(0, ".")

from workflows.order_workflow import OrderWorkflow


async def run_demo():
    """Run a demonstration of the order workflow."""
    print("=" * 60)
    print("Trellis Temporal Order Workflow Demo")
    print("=" * 60)
    print()
    
    # Connect to Temporal
    print("1. Connecting to Temporal server...")
    client = await Client.connect("localhost:7233")
    print("   ✓ Connected")
    print()
    
    # Start workflow
    order_id = f"demo-order-{int(time.time())}"
    payment_id = f"demo-payment-{int(time.time())}"
    
    print(f"2. Starting order workflow...")
    print(f"   Order ID: {order_id}")
    print(f"   Payment ID: {payment_id}")
    
    handle = await client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}",
        task_queue="order-task-queue",
    )
    print(f"   ✓ Workflow started: {handle.id}")
    print()
    
    # Wait for workflow to reach approval step
    print("3. Waiting for order to be validated...")
    await asyncio.sleep(2)
    
    # Query status
    status = await handle.query(OrderWorkflow.get_status)
    print(f"   Current step: {status['current_step']}")
    print(f"   Order details: {status['order_details']}")
    print()
    
    # Demonstrate address update
    print("4. Updating shipping address...")
    new_address = {"address": "123 Demo St, Test City, 12345"}
    await handle.signal(OrderWorkflow.update_address, new_address)
    print(f"   ✓ Address updated to: {new_address['address']}")
    print()
    
    # Approve order
    print("5. Approving manual review...")
    await handle.signal(OrderWorkflow.approve_review)
    print("   ✓ Approval signal sent")
    print()
    
    # Wait for completion
    print("6. Waiting for workflow to complete...")
    print("   (Activities may retry due to flaky_call simulation)")
    
    start_time = time.time()
    result = await handle.result()
    elapsed = time.time() - start_time
    
    print(f"   ✓ Workflow completed in {elapsed:.2f} seconds")
    print(f"   Final result: {result}")
    print()
    
    # Get final status
    final_status = await handle.query(OrderWorkflow.get_status)
    print("7. Final workflow status:")
    print(f"   Step: {final_status['current_step']}")
    print(f"   Approved: {final_status['is_approved']}")
    print(f"   Cancelled: {final_status['is_cancelled']}")
    print()
    
    print("=" * 60)
    print("Demo completed successfully!")
    print("=" * 60)
    print()
    print("Next steps:")
    print("  - Check Temporal UI: http://localhost:8233")
    print("  - View database records with scripts/query_db.py")
    print("  - Try the API endpoints with curl or Postman")


async def run_cancellation_demo():
    """Demonstrate order cancellation."""
    print("=" * 60)
    print("Order Cancellation Demo")
    print("=" * 60)
    print()
    
    client = await Client.connect("localhost:7233")
    
    order_id = f"cancel-demo-{int(time.time())}"
    payment_id = f"cancel-payment-{int(time.time())}"
    
    print(f"Starting order: {order_id}")
    handle = await client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}",
        task_queue="order-task-queue",
    )
    
    await asyncio.sleep(1)
    
    print("Sending cancellation signal...")
    await handle.signal(OrderWorkflow.cancel_order)
    
    result = await handle.result()
    print(f"Final result: {result}")
    print()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "cancel":
        asyncio.run(run_cancellation_demo())
    else:
        asyncio.run(run_demo())
