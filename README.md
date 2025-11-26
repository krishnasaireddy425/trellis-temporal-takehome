# Trellis Temporal Take-Home: Order Lifecycle System

A production-ready order orchestration system built with Temporal, demonstrating fault-tolerant workflows, idempotent operations, and distributed systems best practices.

## Architecture Overview

- **OrderWorkflow**: Parent workflow managing order lifecycle with manual review gate
- **ShippingWorkflow**: Child workflow handling package preparation and dispatch
- **PostgreSQL**: Persistent storage with idempotency guarantees
- **FastAPI**: REST API for workflow control and state inspection
- **Separate Task Queues**: Isolated workers for order and shipping operations

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- pip

## Quick Start

### 1. Start Infrastructure
```bash
# Start Temporal server and PostgreSQL
docker-compose up -d

# Wait for services to be ready (about 10 seconds)
sleep 10
```

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Initialize Database
```bash
python scripts/init_db.py
```

### 4. Start Workers
```bash
# Terminal 1: Order worker
python workers/order_worker.py

# Terminal 2: Shipping worker (separate task queue)
python workers/shipping_worker.py
```

### 5. Start API Server
```bash
# Terminal 3: API server
python api/server.py
```

The API will be available at `http://localhost:8000`

## Usage

### Starting an Order
```bash
curl -X POST http://localhost:8000/orders/order-123/start \
  -H "Content-Type: application/json" \
  -d '{"payment_id": "pay-456"}'
```

### Approving Manual Review
```bash
curl -X POST http://localhost:8000/orders/order-123/signals/approve
```

### Checking Order Status
```bash
curl http://localhost:8000/orders/order-123/status
```

### Updating Shipping Address
```bash
curl -X POST http://localhost:8000/orders/order-123/signals/update-address \
  -H "Content-Type: application/json" \
  -d '{"address": "123 New St, City, 12345"}'
```

### Canceling an Order
```bash
curl -X POST http://localhost:8000/orders/order-123/signals/cancel
```

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/orders/{order_id}/start` | POST | Start order workflow (requires `payment_id` in body) |
| `/orders/{order_id}/status` | GET | Get current order state and history |
| `/orders/{order_id}/signals/approve` | POST | Approve manual review |
| `/orders/{order_id}/signals/cancel` | POST | Cancel order before shipment |
| `/orders/{order_id}/signals/update-address` | POST | Update shipping address |
| `/health` | GET | Health check |

## Database Schema

### Orders Table
```sql
CREATE TABLE orders (
    id VARCHAR(255) PRIMARY KEY,
    state VARCHAR(50) NOT NULL,
    address_json JSONB,
    items_json JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Payments Table (with Idempotency)
```sql
CREATE TABLE payments (
    payment_id VARCHAR(255) PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    amount DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(payment_id)  -- Ensures idempotency
);
```

### Events Table (Audit Trail)
```sql
CREATE TABLE events (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload_json JSONB,
    ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Temporal Features Demonstrated

### 1. **Workflow Orchestration**
- Parent-child workflow relationships
- Signal handling for external events
- Timer-based manual review gates
- Graceful cancellation and compensation

### 2. **Fault Tolerance**
- Activity retries with exponential backoff
- Timeout handling (start-to-close: 10s)
- Automatic recovery from failures
- Idempotent payment processing

### 3. **Task Queue Isolation**
- Order operations: `order-task-queue`
- Shipping operations: `shipping-task-queue`
- Independent scaling and deployment

### 4. **Observability**
- Structured logging with order/payment IDs
- Event sourcing in database
- Query handlers for live state inspection
- Retry count tracking

## Testing

Run the test suite:
```bash
pytest tests/ -v
```

Tests include:
- ✅ Successful order flow end-to-end
- ✅ Payment idempotency verification
- ✅ Order cancellation handling
- ✅ Activity retry behavior
- ✅ Signal handling
- ✅ Child workflow communication

## Project Structure
```
trellis-temporal-takehome/
├── workflows/
│   ├── order_workflow.py      # Parent workflow
│   └── shipping_workflow.py   # Child workflow
├── activities/
│   ├── order_activities.py    # Order-related activities
│   └── shipping_activities.py # Shipping activities
├── workers/
│   ├── order_worker.py        # Order task queue worker
│   └── shipping_worker.py     # Shipping task queue worker
├── api/
│   └── server.py              # FastAPI server
├── database/
│   ├── db.py                  # Database connection
│   └── schema.sql             # Database schema
├── functions/
│   └── business_logic.py      # Business functions with flaky_call
├── tests/
│   ├── test_workflows.py      # Workflow tests
│   └── test_idempotency.py    # Idempotency tests
├── scripts/
│   ├── init_db.py             # Database initialization
│   ├── demo.py                # Interactive demonstration
│   └── query_db.py            # Database inspection
├── docker-compose.yml         # Infrastructure setup
├── requirements.txt
└── README.md
```

## Key Implementation Details

### Idempotency Strategy

Payment activities use PostgreSQL's `ON CONFLICT DO NOTHING` to ensure idempotent operations:
```python
INSERT INTO payments (payment_id, order_id, status, amount)
VALUES ($1, $2, $3, $4)
ON CONFLICT (payment_id) DO NOTHING
RETURNING payment_id;
```

If a payment_id already exists, the insert is skipped and we treat it as already processed.

### Retry Configuration

Activities are configured with aggressive retries to handle `flaky_call()`:
```python
@activity.defn(
    start_to_close_timeout=timedelta(seconds=10),
    retry_policy=RetryPolicy(
        initial_interval=timedelta(seconds=1),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=5),
        maximum_attempts=5,
    )
)
```

### 15-Second Workflow Constraint

The entire workflow completes within 15 seconds through:
- Tight activity timeouts (10s start-to-close)
- Fast retry intervals (1-5s)
- Maximum 5 retry attempts per activity
- Manual review timer can be approved immediately via signal

## Monitoring & Debugging

### View Workflow History (Temporal UI)
```bash
open http://localhost:8233
```

### Check Logs
```bash
# Worker logs
tail -f logs/order_worker.log
tail -f logs/shipping_worker.log

# API logs
tail -f logs/api.log
```

### Query Database
```bash
# Connect to PostgreSQL
docker exec -it temporal-postgres psql -U temporal -d orders

# Check order status
SELECT * FROM orders WHERE id = 'order-123';

# View payment records
SELECT * FROM payments WHERE order_id = 'order-123';

# Audit trail
SELECT * FROM events WHERE order_id = 'order-123' ORDER BY ts DESC;
```

## Troubleshooting

### Workers not connecting

Check Temporal server is running:
```bash
docker ps | grep temporal
```

### Database connection errors

Verify PostgreSQL is accessible:
```bash
docker exec temporal-postgres pg_isready -U temporal
```

### Activity timeouts

The `flaky_call()` function intentionally causes failures. Check retry counts in logs.

## Production Considerations

This implementation demonstrates production-ready patterns:

1. **Database-backed state**: All critical state persisted
2. **Idempotent operations**: Safe retries for all side effects
3. **Structured logging**: JSON logs with trace IDs
4. **Health checks**: API endpoints for monitoring
5. **Graceful shutdown**: Workers handle termination signals
6. **Schema migrations**: Version-controlled database changes

## License

MIT
