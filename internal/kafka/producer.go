package kafka

import (
	"encoding/json"
	"fmt"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/sirupsen/logrus"
)

type Producer struct {
	producer *kafka.Producer
	topic    string
	logger   *logrus.Logger
}

func NewProducer(cfg config.KafkaConfig, logger *logrus.Logger) (*Producer, error) {
	configMap := &kafka.ConfigMap{
		"bootstrap.servers": cfg.Brokers[0],
		"compression.type":  cfg.Producer.Compression,
		"acks":              cfg.Producer.RequiredAcks,
	}

	producer, err := kafka.NewProducer(configMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka producer: %w", err)
	}

	p := &Producer{
		producer: producer,
		topic:    cfg.Topic,
		logger:   logger,
	}

	// Start delivery report handler
	go p.handleDeliveryReports()

	return p, nil
}

func (p *Producer) handleDeliveryReports() {
	for e := range p.producer.Events() {
		switch ev := e.(type) {
		case *kafka.Message:
			if ev.TopicPartition.Error != nil {
				p.logger.WithError(ev.TopicPartition.Error).Error("Failed to deliver message")
			} else {
				p.logger.WithFields(logrus.Fields{
					"topic":     *ev.TopicPartition.Topic,
					"partition": ev.TopicPartition.Partition,
					"offset":    ev.TopicPartition.Offset,
				}).Debug("Message delivered")
			}
		}
	}
}

// Produce sends a message to Kafka
func (p *Producer) Produce(message *models.Message) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	kafkaMsg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &p.topic,
			Partition: kafka.PartitionAny,
		},
		Value: data,
		Key:   []byte(message.TableName),
	}

	if err := p.producer.Produce(kafkaMsg, nil); err != nil {
		return fmt.Errorf("failed to produce message: %w", err)
	}

	p.logger.WithFields(logrus.Fields{
		"table":   message.TableName,
		"records": len(message.Records),
		"bytes":   len(data),
	}).Info("Produced message to Kafka")

	return nil
}

// Flush waits for all messages to be delivered
func (p *Producer) Flush(timeoutMs int) int {
	return p.producer.Flush(timeoutMs)
}

// Close closes the producer
func (p *Producer) Close() {
	p.logger.Info("Closing Kafka producer")
	p.producer.Close()
}
