package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/database"
	"html-table-kafka/internal/kafka"
	"html-table-kafka/internal/models"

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

	logger.Info("Starting HTML Table Consumer")

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// Run consumer
	if err := runConsumer(cfg, logger, sigChan); err != nil {
		logger.WithError(err).Fatal("Consumer failed")
	}

	logger.Info("Consumer shut down gracefully")
}

func runConsumer(cfg *config.Config, logger *logrus.Logger, sigChan chan os.Signal) error {
	// Initialize database
	db, err := database.New(cfg.Database, logger)
	if err != nil {
		return fmt.Errorf("failed to initialize database: %w", err)
	}
	defer db.Close()

	// Create Kafka consumer
	consumer, err := kafka.NewConsumer(cfg.Kafka, logger)
	if err != nil {
		return fmt.Errorf("failed to create Kafka consumer: %w", err)
	}
	defer consumer.Close()

	// Create message handler
	handler := func(message *models.Message) error {
		logger.WithFields(logrus.Fields{
			"table":   message.TableName,
			"records": len(message.Records),
		}).Info("Processing message")

		// Insert records into database
		if err := db.InsertRecords(message); err != nil {
			return fmt.Errorf("failed to insert records: %w", err)
		}

		logger.WithFields(logrus.Fields{
			"table":   message.TableName,
			"records": len(message.Records),
		}).Info("Successfully inserted records into database")

		return nil
	}

	// Start consuming in a goroutine
	errChan := make(chan error, 1)
	go func() {
		errChan <- consumer.Consume(handler)
	}()

	// Wait for shutdown signal or error
	select {
	case <-sigChan:
		logger.Info("Received shutdown signal")
		return nil
	case err := <-errChan:
		return err
	}
}
