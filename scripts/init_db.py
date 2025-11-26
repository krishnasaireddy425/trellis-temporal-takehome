"""Initialize database schema."""
import psycopg2
import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,  # Changed from 5432 to 5433
    "user": "temporal",
    "password": "temporal",
    "database": "orders",
}


def init_database():
    """Initialize database with schema."""
    print("Connecting to PostgreSQL...")
    
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = True
        cursor = conn.cursor()
        
        print("Connected successfully!")
        
        # Read schema file
        schema_path = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "database", "schema.sql"
        )
        
        with open(schema_path, "r") as f:
            schema_sql = f.read()
        
        print("Executing schema...")
        cursor.execute(schema_sql)
        
        print("✓ Database schema initialized successfully!")
        
        # Verify tables
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        
        tables = cursor.fetchall()
        print("\nCreated tables:")
        for table in tables:
            print(f"  - {table[0]}")
        
        cursor.close()
        conn.close()
        
    except psycopg2.Error as e:
        print(f"✗ Database error: {e}")
        sys.exit(1)
    except FileNotFoundError:
        print(f"✗ Schema file not found at {schema_path}")
        sys.exit(1)
    except Exception as e:
        print(f"✗ Unexpected error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    init_database()
