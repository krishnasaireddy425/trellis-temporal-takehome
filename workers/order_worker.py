"""Order worker - processes order-task-queue."""
import asyncio
import logging
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from temporalio.client import Client
from temporalio.worker import Worker

from workflows.order_workflow import OrderWorkflow
from activities.order_activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
)
from database.db import db

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


async def main():
    """Start order worker."""
    # Connect to Temporal server
    client = await Client.connect("localhost:7233")
    logger.info("Connected to Temporal server")
    
    # Connect to database
    await db.connect()
    logger.info("Connected to database")
    
    # Create worker
    worker = Worker(
        client,
        task_queue="order-task-queue",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    )
    
    logger.info("Order worker started on task queue: order-task-queue")
    logger.info("Registered workflows: OrderWorkflow")
    logger.info(
        "Registered activities: receive_order, validate_order, charge_payment"
    )
    
    try:
        await worker.run()
    except KeyboardInterrupt:
        logger.info("Order worker shutting down...")
    finally:
        await db.close()
        logger.info("Database connection closed")


if __name__ == "__main__":
    asyncio.run(main())
