package models

import "html-table-kafka/internal/schema"

// TableRecord represents a single row from the table with metadata
type TableRecord struct {
	Schema    *schema.Schema `json:"schema"`
	Data      []string       `json:"data"`
	RowNumber int            `json:"row_number"`
}

// Message represents the Kafka message structure
type Message struct {
	TableName string         `json:"table_name"`
	Schema    *schema.Schema `json:"schema"`
	Records   []TableRecord  `json:"records"`
	Timestamp int64          `json:"timestamp"`
}
