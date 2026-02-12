package kafka

import (
	"encoding/json"
	"fmt"
	"time"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/sirupsen/logrus"
)

type Consumer struct {
	consumer *kafka.Consumer
	logger   *logrus.Logger
}

func NewConsumer(cfg config.KafkaConfig, logger *logrus.Logger) (*Consumer, error) {
	configMap := &kafka.ConfigMap{
		"bootstrap.servers":  cfg.Brokers[0],
		"group.id":           cfg.Consumer.GroupID,
		"auto.offset.reset":  cfg.Consumer.AutoOffsetReset,
		"enable.auto.commit": cfg.Consumer.EnableAutoCommit,
	}

	consumer, err := kafka.NewConsumer(configMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	if err := consumer.Subscribe(cfg.Topic, nil); err != nil {
		consumer.Close()
		return nil, fmt.Errorf("failed to subscribe to topic: %w", err)
	}

	logger.WithField("topic", cfg.Topic).Info("Subscribed to Kafka topic")

	return &Consumer{
		consumer: consumer,
		logger:   logger,
	}, nil
}

// Consume reads messages from Kafka and sends them to the handler
func (c *Consumer) Consume(handler func(*models.Message) error) error {
	c.logger.Info("Starting Kafka consumer")

	for {
		msg, err := c.consumer.ReadMessage(10 * time.Second)
		if err != nil {
			if err.(kafka.Error).Code() == kafka.ErrTimedOut {
				continue
			}
			c.logger.WithError(err).Error("Error reading message")
			continue
		}

		c.logger.WithFields(logrus.Fields{
			"partition": msg.TopicPartition.Partition,
			"offset":    msg.TopicPartition.Offset,
			"bytes":     len(msg.Value),
		}).Debug("Received message")

		var message models.Message
		if err := json.Unmarshal(msg.Value, &message); err != nil {
			c.logger.WithError(err).Error("Failed to unmarshal message")
			continue
		}

		if err := handler(&message); err != nil {
			c.logger.WithError(err).Error("Failed to handle message")
			// Continue processing other messages
			continue
		}

		c.logger.WithFields(logrus.Fields{
			"table":   message.TableName,
			"records": len(message.Records),
		}).Info("Successfully processed message")
	}
}

// Close closes the consumer
func (c *Consumer) Close() error {
	c.logger.Info("Closing Kafka consumer")
	return c.consumer.Close()
}
