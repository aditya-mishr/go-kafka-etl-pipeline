.PHONY: help build run-producer run-consumer clean docker-up docker-down test

help:
	@echo "Available targets:"
	@echo "  build          - Build producer and consumer binaries"
	@echo "  run-producer   - Run the producer"
	@echo "  run-consumer   - Run the consumer"
	@echo "  docker-up      - Start Docker services (Kafka, MySQL)"
	@echo "  docker-down    - Stop Docker services"
	@echo "  clean          - Remove built binaries"
	@echo "  test           - Run tests"

build:
	@echo "Building producer..."
	@go build -o bin/producer cmd/producer/main.go
	@echo "Building consumer..."
	@go build -o bin/consumer cmd/consumer/main.go
	@echo "Build complete!"

run-producer: build
	@./bin/producer

run-consumer: build
	@./bin/consumer

docker-up:
	@echo "Starting Docker services..."
	@docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 30
	@echo "Services are ready!"

docker-down:
	@echo "Stopping Docker services..."
	@docker-compose down -v

clean:
	@echo "Cleaning up..."
	@rm -rf bin/
	@echo "Clean complete!"

test:
	@go test -v ./...

deps:
	@echo "Downloading dependencies..."
	@go mod download
	@echo "Dependencies downloaded!"

all: docker-up deps build
	@echo "Setup complete! Run 'make run-producer' and 'make run-consumer' in separate terminals"
