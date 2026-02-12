#!/bin/bash

set -e

echo "=========================================="
echo "HTML Table to Database via Kafka - Setup"
echo "=========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if running on Ubuntu/Debian
if [ ! -f /etc/os-release ]; then
    echo -e "${RED}Error: Cannot detect OS${NC}"
    exit 1
fi

source /etc/os-release
if [[ "$ID" != "ubuntu" && "$ID" != "debian" ]]; then
    echo -e "${YELLOW}Warning: This script is designed for Ubuntu/Debian. Your OS: $ID${NC}"
    read -p "Continue anyway? (y/n) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        exit 1
    fi
fi

echo -e "${GREEN}Step 1: Checking prerequisites...${NC}"

# Check if Go is installed
if ! command -v go &> /dev/null; then
    echo -e "${YELLOW}Go is not installed. Installing Go 1.21.5...${NC}"
    
    cd /tmp
    wget -q https://go.dev/dl/go1.21.5.linux-amd64.tar.gz
    sudo rm -rf /usr/local/go
    sudo tar -C /usr/local -xzf go1.21.5.linux-amd64.tar.gz
    
    # Add to PATH
    if ! grep -q "/usr/local/go/bin" ~/.bashrc; then
        echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
    fi
    
    export PATH=$PATH:/usr/local/go/bin
    
    echo -e "${GREEN}Go installed successfully!${NC}"
    go version
else
    echo -e "${GREEN}Go is already installed: $(go version)${NC}"
fi

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo -e "${YELLOW}Docker is not installed. Installing Docker...${NC}"
    
    sudo apt-get update -qq
    sudo apt-get install -y -qq docker.io
    sudo systemctl start docker
    sudo systemctl enable docker
    sudo usermod -aG docker $USER
    
    echo -e "${GREEN}Docker installed successfully!${NC}"
else
    echo -e "${GREEN}Docker is already installed: $(docker --version)${NC}"
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null; then
    echo -e "${YELLOW}Docker Compose is not installed. Installing...${NC}"
    
    sudo apt-get install -y -qq docker-compose
    
    echo -e "${GREEN}Docker Compose installed successfully!${NC}"
else
    echo -e "${GREEN}Docker Compose is already installed: $(docker-compose --version)${NC}"
fi

echo ""
echo -e "${GREEN}Step 2: Installing Go dependencies...${NC}"
go mod download

echo ""
echo -e "${GREEN}Step 3: Starting Docker services (Kafka, Zookeeper, MySQL)...${NC}"
docker-compose up -d

echo ""
echo -e "${YELLOW}Waiting 30 seconds for services to initialize...${NC}"
sleep 30

echo ""
echo -e "${GREEN}Step 4: Building applications...${NC}"
go build -o bin/producer cmd/producer/main.go
go build -o bin/consumer cmd/consumer/main.go

echo ""
echo -e "${GREEN}=========================================="
echo "Setup completed successfully!"
echo "==========================================${NC}"
echo ""
echo "To run the application:"
echo ""
echo "  Terminal 1 (Producer):"
echo "    ./bin/producer"
echo ""
echo "  Terminal 2 (Consumer):"
echo "    ./bin/consumer"
echo ""
echo "Or use Make commands:"
echo "  make run-producer"
echo "  make run-consumer"
echo ""
echo "To stop services:"
echo "  docker-compose down -v"
echo ""
echo -e "${YELLOW}Note: If you just installed Docker, you may need to log out and back in"
echo "      for group permissions to take effect.${NC}"
echo ""
