#!/bin/bash

# Quick test script to verify the setup

set -e

echo "Testing HTML Table to Database Pipeline"
echo "========================================"
echo ""

# Check if services are running
echo "1. Checking Docker services..."
if ! docker ps | grep -q kafka; then
    echo "❌ Kafka is not running. Run: docker-compose up -d"
    exit 1
fi

if ! docker ps | grep -q mysql; then
    echo "❌ MySQL is not running. Run: docker-compose up -d"
    exit 1
fi

echo "✓ Docker services are running"
echo ""

# Check if binaries exist
echo "2. Checking binaries..."
if [ ! -f "bin/producer" ]; then
    echo "❌ Producer binary not found. Run: make build"
    exit 1
fi

if [ ! -f "bin/consumer" ]; then
    echo "❌ Consumer binary not found. Run: make build"
    exit 1
fi

echo "✓ Binaries are built"
echo ""

# Test database connection
echo "3. Testing database connection..."
MYSQL_CONTAINER=$(docker ps --format "{{.Names}}" | grep mysql)

if [ -z "$MYSQL_CONTAINER" ]; then
    echo "❌ MySQL container not found"
    exit 1
fi

echo "   Using container: $MYSQL_CONTAINER"

if docker exec $MYSQL_CONTAINER mysql -uappuser -papppassword -e "SELECT 1" tabledata &> /dev/null; then
    echo "✓ Database connection successful"
else
    echo "❌ Database connection failed"
    echo "   Checking MySQL logs..."
    docker logs $MYSQL_CONTAINER --tail 10
    exit 1
fi

echo ""
echo "4. Testing Kafka..."
KAFKA_CONTAINER=$(docker ps --format "{{.Names}}" | grep kafka)
# Create test topic if not exists
docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic html-table-data --partitions 1 --replication-factor 1 &> /dev/null
echo "✓ Kafka is accessible"

echo ""
echo "========================================"
echo "All checks passed! ✓"
echo "========================================"
echo ""
echo "You can now run:"
echo "  Terminal 1: ./bin/producer"
echo "  Terminal 2: ./bin/consumer"
echo ""
