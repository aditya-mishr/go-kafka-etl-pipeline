# Quick Start Guide

## Prerequisites Check

Before starting, ensure you have:
- Ubuntu 20.04+ (or similar Linux distribution)
- At least 4GB RAM
- 10GB free disk space
- Internet connection

## Installation Steps

### Step 1: Make Scripts Executable

```bash
chmod +x setup.sh test.sh
```

### Step 2: Run Setup Script

```bash
./setup.sh
```

This will:
- Install Go 1.21.5 (if not present)
- Install Docker and Docker Compose (if not present)
- Download Go dependencies
- Start Kafka, Zookeeper, and MySQL containers
- Build producer and consumer binaries

**Note**: If Docker was just installed, you may need to log out and back in for group permissions to take effect.

### Step 3: Verify Setup

```bash
./test.sh
```

This checks:
- Docker services are running
- Binaries are built
- Database is accessible
- Kafka is ready

## Running the Application

### Option 1: Using Binaries

Open two terminal windows:

**Terminal 1 - Producer**:
```bash
./bin/producer
```

**Terminal 2 - Consumer**:
```bash
./bin/consumer
```

### Option 2: Using Make

**Terminal 1 - Producer**:
```bash
make run-producer
```

**Terminal 2 - Consumer**:
```bash
make run-consumer
```

## What Happens?

1. **Producer**:
   - Fetches HTML from Wikipedia (list of countries by population)
   - Parses the HTML table
   - Infers column types (INT, VARCHAR, etc.)
   - Publishes data to Kafka topic `html-table-data`

2. **Consumer**:
   - Subscribes to Kafka topic
   - Receives the message
   - Creates a table in MySQL with inferred schema
   - Inserts all records in batches

## Verify Results

### Check Kafka Messages

```bash
docker exec html-table-kafka-kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic html-table-data \
  --from-beginning \
  --max-messages 1
```

### Check Database

```bash
# Connect to MySQL
docker exec -it html-table-kafka-mysql-1 mysql -uappuser -papppassword tabledata

# Inside MySQL shell:
SHOW TABLES;
DESCRIBE extracted_table_YYYYMMDD_HHMMSS;  # Use actual table name
SELECT COUNT(*) FROM extracted_table_YYYYMMDD_HHMMSS;
SELECT * FROM extracted_table_YYYYMMDD_HHMMSS LIMIT 10;
```

## Customization

### Change Target URL

Edit `config.yaml`:

```yaml
server:
  url: "https://your-url-with-html-table.com"
```

Or set environment variable:

```bash
export SERVER_URL="https://your-url-with-html-table.com"
./bin/producer
```

### Adjust Batch Size

Edit `config.yaml`:

```yaml
database:
  batch_size: 200  # Increase for better performance
```

### Change Log Level

Edit `config.yaml`:

```yaml
logging:
  level: "debug"  # Options: debug, info, warn, error
```

## Stopping the Application

### Stop Producer/Consumer

Press `Ctrl+C` in each terminal

### Stop Docker Services

```bash
docker-compose down
```

### Stop and Remove All Data

```bash
docker-compose down -v
```

## Common Commands

### View Logs

```bash
# Docker services
docker-compose logs -f kafka
docker-compose logs -f mysql

# Application (if running in background)
./bin/producer 2>&1 | tee producer.log
./bin/consumer 2>&1 | tee consumer.log
```

### Restart Services

```bash
docker-compose restart kafka
docker-compose restart mysql
```

### Rebuild Application

```bash
make clean
make build
```

### Check Service Status

```bash
docker-compose ps
```

## Testing Different URLs

Here are some URLs with HTML tables you can try:

1. **Wikipedia - Countries by Population**
   ```
   https://en.wikipedia.org/wiki/List_of_countries_and_dependencies_by_population
   ```

2. **Wikipedia - Countries by Area**
   ```
   https://en.wikipedia.org/wiki/List_of_countries_and_dependencies_by_area
   ```

3. **Wikipedia - US States by Population**
   ```
   https://en.wikipedia.org/wiki/List_of_states_and_territories_of_the_United_States_by_population
   ```

4. **Wikipedia - Programming Languages**
   ```
   https://en.wikipedia.org/wiki/Comparison_of_programming_languages
   ```

## Performance Tips

### For Large Tables (10k+ rows)

1. Increase batch size:
   ```yaml
   database:
     batch_size: 500
   ```

2. Increase connection pool:
   ```yaml
   database:
     max_open_conns: 50
   ```

3. Increase Kafka message size:
   ```yaml
   kafka:
     producer:
       max_message_bytes: 10485760  # 10MB
   ```

### For Multiple Tables

Run multiple producer instances with different URLs:

```bash
# Terminal 1
SERVER_URL="https://url1.com" ./bin/producer

# Terminal 2
SERVER_URL="https://url2.com" ./bin/producer

# Terminal 3 (single consumer handles all)
./bin/consumer
```

## Troubleshooting

If you encounter issues, see [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for detailed solutions.

### Quick Fixes

**Services not starting?**
```bash
docker-compose down -v
docker-compose up -d
sleep 30
```

**Build errors?**
```bash
go mod download
go mod tidy
make clean
make build
```

**Permission denied?**
```bash
sudo usermod -aG docker $USER
newgrp docker
```

## Next Steps

1. **Explore the Code**: Check out the internal packages to understand the implementation
2. **Customize**: Modify the schema inference logic or add new data types
3. **Scale**: Run multiple consumers for parallel processing
4. **Monitor**: Add Prometheus metrics and Grafana dashboards
5. **Extend**: Add support for CSV, JSON, or other formats

## Architecture

For detailed architecture documentation, see [ARCHITECTURE.md](ARCHITECTURE.md).

## Support

For issues and questions:
1. Check logs for error messages
2. Review [TROUBLESHOOTING.md](TROUBLESHOOTING.md)
3. Verify all prerequisites are met
4. Ensure no port conflicts (9092, 3306, 2181)

## Clean Up

To completely remove everything:

```bash
# Stop services
docker-compose down -v

# Remove binaries
make clean

# Remove Docker images (optional)
docker rmi confluentinc/cp-kafka:7.5.0
docker rmi confluentinc/cp-zookeeper:7.5.0
docker rmi mysql:8.0
```

---

**Congratulations!** You now have a fully functional HTML table extraction pipeline running with Kafka and MySQL.
