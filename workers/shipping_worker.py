import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import asyncio
import logging
from temporalio.client import Client
from temporalio.worker import Worker

from workflows.shipping_workflow import ShippingWorkflow
from activities.shipping_activities import (
    prepare_package_activity,
    dispatch_carrier_activity,
)
from database.db import db

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


async def main():
    """Start shipping worker."""
    # Connect to Temporal server
    client = await Client.connect("localhost:7233")
    logger.info("Connected to Temporal server")
    
    # Connect to database
    await db.connect()
    logger.info("Connected to database")
    
    # Create worker on separate task queue
    worker = Worker(
        client,
        task_queue="shipping-task-queue",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
        ],
    )
    
    logger.info("Shipping worker started on task queue: shipping-task-queue")
    logger.info("Registered workflows: ShippingWorkflow")
    logger.info("Registered activities: prepare_package, dispatch_carrier")
    
    try:
        await worker.run()
    except KeyboardInterrupt:
        logger.info("Shipping worker shutting down...")
    finally:
        await db.close()
        logger.info("Database connection closed")


if __name__ == "__main__":
    asyncio.run(main())
