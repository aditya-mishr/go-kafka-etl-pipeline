# HTML Table to Database via Kafka

A production-ready Go application that fetches HTML tables from URLs, infers schema, streams data through Kafka, and persists to a relational database.

## Prerequisites

- Ubuntu 20.04+ (or similar Linux distribution)
- Go 1.21+
- Docker & Docker Compose (for Kafka and MySQL)

## Quick Setup

### 1. Install Go (if not installed)
```bash
wget https://go.dev/dl/go1.21.5.linux-amd64.tar.gz
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go1.21.5.linux-amd64.tar.gz
echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
source ~/.bashrc
go version
```

### 2. Install Docker & Docker Compose
```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose
sudo systemctl start docker
sudo systemctl enable docker
sudo usermod -aG docker $USER
newgrp docker
```

### 3. Start Infrastructure
```bash
docker-compose up -d
```

Wait 30 seconds for services to initialize.

### 4. Build and Run
```bash
# Install dependencies
go mod download

# Build
go build -o bin/producer cmd/producer/main.go
go build -o bin/consumer cmd/consumer/main.go

# Run Producer (in one terminal)
./bin/producer

# Run Consumer (in another terminal)
./bin/consumer
```

## Configuration

Edit `config.yaml` to customize:
- Target URL
- Kafka settings
- Database credentials
- Retry policies
- Logging levels

## Architecture

```
URL → Producer → Kafka → Consumer → MySQL
         ↓                    ↓
    Schema Inference    Dynamic Table Creation
```

## Testing

The default configuration fetches data from Wikipedia's list of countries by population.

## Cleanup

```bash
docker-compose down -v
rm -rf bin/
```
