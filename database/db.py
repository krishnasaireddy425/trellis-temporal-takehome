"""Database connection and operations."""
import asyncpg
import json
from typing import Dict, Any, List, Optional
import logging

logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,  # Changed from 5432 to 5433
    "user": "temporal",
    "password": "temporal",
    "database": "orders",
    "min_size": 2,
    "max_size": 10,
}


class Database:
    """Database connection manager."""
    
    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
    
    async def connect(self):
        """Create database connection pool."""
        if self.pool is None:
            self.pool = await asyncpg.create_pool(**DB_CONFIG)
            logger.info("Database connection pool created")
    
    async def close(self):
        """Close database connection pool."""
        if self.pool:
            await self.pool.close()
            logger.info("Database connection pool closed")
    
    async def execute(self, query: str, *args):
        """Execute a query without returning results."""
        async with self.pool.acquire() as conn:
            return await conn.execute(query, *args)
    
    async def fetch(self, query: str, *args) -> List[Dict[str, Any]]:
        """Execute a query and return all results."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(query, *args)
            return [dict(row) for row in rows]
    
    async def fetchrow(self, query: str, *args) -> Optional[Dict[str, Any]]:
        """Execute a query and return one result."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(query, *args)
            return dict(row) if row else None
    
    async def fetchval(self, query: str, *args):
        """Execute a query and return a single value."""
        async with self.pool.acquire() as conn:
            return await conn.fetchval(query, *args)
    
    # Order operations
    async def insert_order(
        self, order_id: str, items: List[Dict[str, Any]], address: Optional[str] = None
    ):
        """Insert a new order."""
        query = """
            INSERT INTO orders (id, state, items_json, address_json)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (id) DO NOTHING
        """
        await self.execute(
            query,
            order_id,
            "pending",
            json.dumps(items),
            json.dumps({"address": address}) if address else None,
        )
    
    async def update_order_state(self, order_id: str, state: str):
        """Update order state."""
        query = """
            UPDATE orders
            SET state = $1, updated_at = CURRENT_TIMESTAMP
            WHERE id = $2
        """
        await self.execute(query, state, order_id)
    
    async def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        """Get order by ID."""
        query = """
            SELECT id, state, address_json, items_json, created_at, updated_at
            FROM orders
            WHERE id = $1
        """
        return await self.fetchrow(query, order_id)
    
    # Payment operations (idempotent)
    async def insert_payment(
        self, payment_id: str, order_id: str, amount: float
    ) -> bool:
        """
        Insert payment (idempotent).
        Returns True if inserted, False if already exists.
        """
        query = """
            INSERT INTO payments (payment_id, order_id, status, amount)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (payment_id) DO NOTHING
            RETURNING payment_id
        """
        result = await self.fetchval(query, payment_id, order_id, "charged", amount)
        return result is not None
    
    async def get_payment(self, payment_id: str) -> Optional[Dict[str, Any]]:
        """Get payment by ID."""
        query = """
            SELECT payment_id, order_id, status, amount, created_at
            FROM payments
            WHERE payment_id = $1
        """
        return await self.fetchrow(query, payment_id)
    
    # Event operations
    async def insert_event(
        self, order_id: str, event_type: str, payload: Dict[str, Any]
    ):
        """Insert an event for audit trail."""
        query = """
            INSERT INTO events (order_id, event_type, payload_json)
            VALUES ($1, $2, $3)
        """
        await self.execute(query, order_id, event_type, json.dumps(payload))
    
    async def get_events(
        self, order_id: str, limit: int = 50
    ) -> List[Dict[str, Any]]:
        """Get events for an order."""
        query = """
            SELECT order_id, event_type, payload_json, ts
            FROM events
            WHERE order_id = $1
            ORDER BY ts DESC
            LIMIT $2
        """
        return await self.fetch(query, order_id, limit)


# Global database instance
db = Database()
