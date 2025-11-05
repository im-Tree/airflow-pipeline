#!/bin/bash

# Airflow Pipeline Deployment Script
# This script automates the deployment of the Airflow pipeline

set -e  # Exit on error

echo "========================================="
echo "  Airflow Pipeline Deployment Script"
echo "========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo -e "${RED}✗ Docker is not installed. Please install Docker first.${NC}"
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker compose &> /dev/null; then
    echo -e "${RED}✗ Docker Compose is not installed. Please install Docker Compose first.${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Docker and Docker Compose are installed${NC}"
echo ""

# Navigate to .devcontainer directory
cd .devcontainer

echo "Step 1: Building Docker images..."
echo "This may take several minutes on first run..."
docker compose build --no-cache

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Docker images built successfully${NC}"
else
    echo -e "${RED}✗ Failed to build Docker images${NC}"
    exit 1
fi

echo ""
echo "Step 2: Starting Airflow services..."
docker compose up -d

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Airflow services started${NC}"
else
    echo -e "${RED}✗ Failed to start Airflow services${NC}"
    exit 1
fi

echo ""
echo "Step 3: Waiting for services to be healthy..."
echo "This may take 1-2 minutes..."

# Wait for services to be healthy
sleep 10

max_attempts=30
attempt=0

while [ $attempt -lt $max_attempts ]; do
    if docker compose ps | grep -q "healthy"; then
        echo -e "${GREEN}✓ Services are healthy${NC}"
        break
    fi
    
    attempt=$((attempt + 1))
    echo "Waiting... ($attempt/$max_attempts)"
    sleep 5
done

if [ $attempt -eq $max_attempts ]; then
    echo -e "${YELLOW}⚠ Services may not be fully ready yet. Please check manually.${NC}"
fi

echo ""
echo "========================================="
echo "  Deployment Complete!"
echo "========================================="
echo ""
echo "Airflow UI: http://localhost:8080"
echo "Username: airflow"
echo "Password: airflow"
echo ""
echo -e "${YELLOW}IMPORTANT: Before running the DAG, you must:${NC}"
echo "1. Go to Admin → Connections in Airflow UI"
echo "2. Create a new connection with:"
echo "   - Connection Id: postgres_default"
echo "   - Connection Type: Postgres"
echo "   - Host: db"
echo "   - Schema: airflow_db"
echo "   - Login: airflow"
echo "   - Password: airflow"
echo "   - Port: 5432"
echo ""
echo "Then:"
echo "3. Enable the 'sales_analysis_pipeline' DAG"
echo "4. Click 'Trigger DAG' to run it"
echo ""
echo "To view logs: docker compose logs -f"
echo "To stop services: docker compose down"
echo ""
