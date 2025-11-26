"""Query database for order and payment records."""
import asyncio
import sys
import json
from datetime import datetime

sys.path.insert(0, ".")

from database.db import db


async def show_orders():
    """Show all orders."""
    await db.connect()
    
    print("=" * 80)
    print("ORDERS")
    print("=" * 80)
    
    orders = await db.fetch("""
        SELECT id, state, address_json, items_json, created_at, updated_at
        FROM orders
        ORDER BY created_at DESC
        LIMIT 20
    """)
    
    if not orders:
        print("No orders found.")
    else:
        for order in orders:
            print(f"\nOrder ID: {order['id']}")
            print(f"  State: {order['state']}")
            print(f"  Items: {json.loads(order['items_json'])}")
            if order['address_json']:
                print(f"  Address: {json.loads(order['address_json'])}")
            print(f"  Created: {order['created_at']}")
            print(f"  Updated: {order['updated_at']}")
    
    await db.close()


async def show_payments():
    """Show all payments."""
    await db.connect()
    
    print("\n" + "=" * 80)
    print("PAYMENTS")
    print("=" * 80)
    
    payments = await db.fetch("""
        SELECT payment_id, order_id, status, amount, created_at
        FROM payments
        ORDER BY created_at DESC
        LIMIT 20
    """)
    
    if not payments:
        print("No payments found.")
    else:
        for payment in payments:
            print(f"\nPayment ID: {payment['payment_id']}")
            print(f"  Order ID: {payment['order_id']}")
            print(f"  Status: {payment['status']}")
            print(f"  Amount: ${payment['amount']:.2f}")
            print(f"  Created: {payment['created_at']}")
    
    await db.close()


async def show_events(order_id=None):
    """Show event audit trail."""
    await db.connect()
    
    print("\n" + "=" * 80)
    print("EVENT AUDIT TRAIL")
    print("=" * 80)
    
    if order_id:
        events = await db.fetch("""
            SELECT order_id, event_type, payload_json, ts
            FROM events
            WHERE order_id = $1
            ORDER BY ts DESC
            LIMIT 50
        """, order_id)
        print(f"\nEvents for order: {order_id}")
    else:
        events = await db.fetch("""
            SELECT order_id, event_type, payload_json, ts
            FROM events
            ORDER BY ts DESC
            LIMIT 50
        """)
        print("\nRecent events (last 50):")
    
    if not events:
        print("No events found.")
    else:
        for event in events:
            print(f"\n[{event['ts']}] {event['order_id']}")
            print(f"  Type: {event['event_type']}")
            print(f"  Data: {json.loads(event['payload_json'])}")
    
    await db.close()


async def show_stats():
    """Show database statistics."""
    await db.connect()
    
    print("\n" + "=" * 80)
    print("DATABASE STATISTICS")
    print("=" * 80)
    
    # Order counts by state
    states = await db.fetch("""
        SELECT state, COUNT(*) as count
        FROM orders
        GROUP BY state
        ORDER BY count DESC
    """)
    
    print("\nOrders by State:")
    for state in states:
        print(f"  {state['state']}: {state['count']}")
    
    # Payment stats
    payment_stats = await db.fetchrow("""
        SELECT 
            COUNT(*) as total_payments,
            SUM(amount) as total_amount,
            AVG(amount) as avg_amount
        FROM payments
    """)
    
    print("\nPayment Statistics:")
    print(f"  Total Payments: {payment_stats['total_payments']}")
    print(f"  Total Amount: ${payment_stats['total_amount']:.2f}" if payment_stats['total_amount'] else "  Total Amount: $0.00")
    print(f"  Average Amount: ${payment_stats['avg_amount']:.2f}" if payment_stats['avg_amount'] else "  Average Amount: $0.00")
    
    # Event counts
    event_counts = await db.fetch("""
        SELECT event_type, COUNT(*) as count
        FROM events
        GROUP BY event_type
        ORDER BY count DESC
    """)
    
    print("\nEvent Counts by Type:")
    for event in event_counts:
        print(f"  {event['event_type']}: {event['count']}")
    
    await db.close()


async def main():
    """Run all queries."""
    if len(sys.argv) > 1:
        if sys.argv[1] == "orders":
            await show_orders()
        elif sys.argv[1] == "payments":
            await show_payments()
        elif sys.argv[1] == "events":
            order_id = sys.argv[2] if len(sys.argv) > 2 else None
            await show_events(order_id)
        elif sys.argv[1] == "stats":
            await show_stats()
        else:
            print("Usage: python query_db.py [orders|payments|events [order_id]|stats]")
    else:
        # Show everything
        await show_orders()
        await show_payments()
        await show_events()
        await show_stats()


if __name__ == "__main__":
    asyncio.run(main())
