#!/bin/bash
set -e

# Create the temporal database for Temporal server
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    CREATE DATABASE temporal;
    CREATE DATABASE orders;
    GRANT ALL PRIVILEGES ON DATABASE temporal TO temporal;
    GRANT ALL PRIVILEGES ON DATABASE orders TO temporal;
EOSQL

echo "Databases 'temporal' and 'orders' created successfully"
