"""FastAPI server for workflow control and status inspection."""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from temporalio.client import Client
from typing import Dict, Any, Optional
import logging
import uvicorn

from workflows.order_workflow import OrderWorkflow
from database.db import db

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Trellis Order Orchestration API",
    description="Control and monitor order workflows",
    version="1.0.0",
)

# Global Temporal client
temporal_client: Optional[Client] = None


class StartOrderRequest(BaseModel):
    """Request body for starting an order."""
    payment_id: str


class UpdateAddressRequest(BaseModel):
    """Request body for updating address."""
    address: str


@app.on_event("startup")
async def startup():
    """Connect to Temporal and database on startup."""
    global temporal_client
    
    temporal_client = await Client.connect("localhost:7233")
    logger.info("Connected to Temporal server")
    
    await db.connect()
    logger.info("Connected to database")


@app.on_event("shutdown")
async def shutdown():
    """Close connections on shutdown."""
    await db.close()
    logger.info("Database connection closed")


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "temporal_connected": temporal_client is not None,
        "database_connected": db.pool is not None,
    }


@app.post("/orders/{order_id}/start")
async def start_order(order_id: str, request: StartOrderRequest):
    """
    Start an order workflow.
    
    Args:
        order_id: Unique order identifier
        request: Contains payment_id for idempotency
    
    Returns:
        Workflow execution details
    """
    try:
        logger.info(
            f"Starting order workflow: {order_id} with payment: {request.payment_id}"
        )
        
        handle = await temporal_client.start_workflow(
            OrderWorkflow.run,
            args=[order_id, request.payment_id],
            id=f"order-{order_id}",
            task_queue="order-task-queue",
        )
        
        logger.info(f"Order workflow started: {order_id}, run_id: {handle.id}")
        
        return {
            "order_id": order_id,
            "workflow_id": handle.id,
            "payment_id": request.payment_id,
            "status": "started",
        }
        
    except Exception as e:
        logger.error(f"Error starting order workflow {order_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/orders/{order_id}/status")
async def get_order_status(order_id: str):
    """
    Get current order workflow status.
    
    Args:
        order_id: Unique order identifier
    
    Returns:
        Current workflow state, database records, and event history
    """
    try:
        workflow_id = f"order-{order_id}"
        
        # Get workflow handle
        handle = temporal_client.get_workflow_handle(workflow_id)
        
        # Query workflow state
        try:
            workflow_status = await handle.query(OrderWorkflow.get_status)
        except Exception as e:
            logger.warning(f"Could not query workflow {workflow_id}: {e}")
            workflow_status = {"error": "workflow not found or completed"}
        
        # Get database records
        order_record = await db.get_order(order_id)
        events = await db.get_events(order_id, limit=20)
        
        # Try to get workflow description for more details
        try:
            description = await handle.describe()
            execution_info = {
                "status": description.status.name,
                "start_time": description.start_time.isoformat() if description.start_time else None,
                "close_time": description.close_time.isoformat() if description.close_time else None,
            }
        except Exception:
            execution_info = {}
        
        return {
            "order_id": order_id,
            "workflow_status": workflow_status,
            "execution_info": execution_info,
            "database_record": order_record,
            "recent_events": events,
        }
        
    except Exception as e:
        logger.error(f"Error getting order status {order_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/orders/{order_id}/signals/approve")
async def approve_order(order_id: str):
    """
    Send approval signal to order workflow.
    
    Args:
        order_id: Unique order identifier
    
    Returns:
        Signal confirmation
    """
    try:
        workflow_id = f"order-{order_id}"
        handle = temporal_client.get_workflow_handle(workflow_id)
        
        await handle.signal(OrderWorkflow.approve_review)
        
        logger.info(f"Approval signal sent to order {order_id}")
        
        return {
            "order_id": order_id,
            "signal": "approve_review",
            "status": "sent",
        }
        
    except Exception as e:
        logger.error(f"Error sending approval signal to {order_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/orders/{order_id}/signals/cancel")
async def cancel_order(order_id: str):
    """
    Send cancellation signal to order workflow.
    
    Args:
        order_id: Unique order identifier
    
    Returns:
        Signal confirmation
    """
    try:
        workflow_id = f"order-{order_id}"
        handle = temporal_client.get_workflow_handle(workflow_id)
        
        await handle.signal(OrderWorkflow.cancel_order)
        
        logger.info(f"Cancellation signal sent to order {order_id}")
        
        return {
            "order_id": order_id,
            "signal": "cancel_order",
            "status": "sent",
        }
        
    except Exception as e:
        logger.error(f"Error sending cancellation signal to {order_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/orders/{order_id}/signals/update-address")
async def update_address(order_id: str, request: UpdateAddressRequest):
    """
    Send address update signal to order workflow.
    
    Args:
        order_id: Unique order identifier
        request: New address
    
    Returns:
        Signal confirmation
    """
    try:
        workflow_id = f"order-{order_id}"
        handle = temporal_client.get_workflow_handle(workflow_id)
        
        address_dict = {"address": request.address}
        await handle.signal(OrderWorkflow.update_address, address_dict)
        
        logger.info(f"Address update signal sent to order {order_id}")
        
        return {
            "order_id": order_id,
            "signal": "update_address",
            "new_address": request.address,
            "status": "sent",
        }
        
    except Exception as e:
        logger.error(f"Error sending address update signal to {order_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info",
    )
