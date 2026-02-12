package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/fetcher"
	"html-table-kafka/internal/kafka"
	"html-table-kafka/internal/models"
	"html-table-kafka/internal/parser"
	"html-table-kafka/internal/schema"

	"github.com/sirupsen/logrus"
)

func main() {
	// Initialize logger
	logger := logrus.New()
	logger.SetFormatter(&logrus.JSONFormatter{})
	logger.SetLevel(logrus.InfoLevel)

	// Load configuration
	cfg, err := config.Load("config.yaml")
	if err != nil {
		logger.WithError(err).Fatal("Failed to load configuration")
	}

	// Set log level from config
	if level, err := logrus.ParseLevel(cfg.Logging.Level); err == nil {
		logger.SetLevel(level)
	}

	logger.Info("Starting HTML Table Producer")

	// Create context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		logger.Info("Received shutdown signal")
		cancel()
	}()

	// Run producer
	if err := runProducer(ctx, cfg, logger); err != nil {
		logger.WithError(err).Fatal("Producer failed")
	}

	logger.Info("Producer completed successfully")
}

func runProducer(ctx context.Context, cfg *config.Config, logger *logrus.Logger) error {
	// Initialize components
	htmlFetcher := fetcher.New(cfg.Server, logger)
	htmlParser := parser.New(logger)
	schemaInferrer := schema.NewInferrer(cfg.Schema.Inference, logger)

	// Create Kafka producer
	producer, err := kafka.NewProducer(cfg.Kafka, logger)
	if err != nil {
		return fmt.Errorf("failed to create Kafka producer: %w", err)
	}
	defer producer.Close()

	// Fetch HTML data
	logger.WithField("url", cfg.Server.URL).Info("Fetching HTML data")
	htmlData, err := htmlFetcher.Fetch(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch HTML: %w", err)
	}

	// Parse HTML tables
	logger.Info("Parsing HTML tables")
	tables, err := htmlParser.Parse(htmlData)
	if err != nil {
		return fmt.Errorf("failed to parse HTML: %w", err)
	}

	logger.WithField("count", len(tables)).Info("Found tables")

	// Process the largest table (or you can process all tables)
	table := parser.GetLargestTable(tables)
	logger.WithFields(logrus.Fields{
		"columns": len(table.Headers),
		"rows":    len(table.Rows),
	}).Info("Processing largest table")

	// Infer schema
	tableName := cfg.Database.TablePrefix + "table_" + time.Now().Format("20060102_150405")
	logger.WithField("table", tableName).Info("Inferring schema")

	tableSchema, err := schemaInferrer.InferSchema(table, tableName)
	if err != nil {
		return fmt.Errorf("failed to infer schema: %w", err)
	}

	logger.WithFields(logrus.Fields{
		"table":   tableName,
		"columns": len(tableSchema.Columns),
	}).Info("Schema inferred successfully")

	// Log schema details
	for _, col := range tableSchema.Columns {
		logger.WithFields(logrus.Fields{
			"column": col.Name,
			"type":   col.Type,
			"length": col.Length,
		}).Debug("Column schema")
	}

	// Create records
	records := make([]models.TableRecord, len(table.Rows))
	for i, row := range table.Rows {
		records[i] = models.TableRecord{
			Schema:    tableSchema,
			Data:      row,
			RowNumber: i + 1,
		}
	}

	// Create message
	message := &models.Message{
		TableName: tableName,
		Schema:    tableSchema,
		Records:   records,
		Timestamp: time.Now().Unix(),
	}

	// Produce to Kafka
	logger.Info("Publishing message to Kafka")
	if err := producer.Produce(message); err != nil {
		return fmt.Errorf("failed to produce message: %w", err)
	}

	// Wait for messages to be delivered
	logger.Info("Flushing messages")
	remaining := producer.Flush(30000) // 30 seconds timeout
	if remaining > 0 {
		logger.WithField("remaining", remaining).Warn("Some messages were not delivered")
	}

	logger.WithFields(logrus.Fields{
		"table":   tableName,
		"records": len(records),
	}).Info("Successfully published data to Kafka")

	return nil
}
