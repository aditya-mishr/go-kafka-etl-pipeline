package database

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/models"
	"html-table-kafka/internal/schema"

	_ "github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"
)

type Database struct {
	db     *sql.DB
	config config.DatabaseConfig
	logger *logrus.Logger
}

func New(cfg config.DatabaseConfig, logger *logrus.Logger) (*Database, error) {
	db, err := sql.Open(cfg.Driver, cfg.GetDSN())
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Configure connection pool
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	// Test connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	logger.Info("Successfully connected to database")

	return &Database{
		db:     db,
		config: cfg,
		logger: logger,
	}, nil
}

// CreateTable creates a table based on the schema
func (d *Database) CreateTable(schema *schema.Schema) error {
	sql := schema.GenerateCreateTableSQL()

	d.logger.WithFields(logrus.Fields{
		"table": schema.TableName,
		"sql":   sql,
	}).Debug("Creating table")

	if _, err := d.db.Exec(sql); err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	d.logger.WithField("table", schema.TableName).Info("Table created successfully")
	return nil
}

// InsertRecords inserts records into the database in batches
func (d *Database) InsertRecords(message *models.Message) error {
	if len(message.Records) == 0 {
		return nil
	}

	// Ensure table exists
	if err := d.CreateTable(message.Schema); err != nil {
		return fmt.Errorf("failed to ensure table exists: %w", err)
	}

	// Insert in batches
	batchSize := d.config.BatchSize
	totalRecords := len(message.Records)

	for i := 0; i < totalRecords; i += batchSize {
		end := i + batchSize
		if end > totalRecords {
			end = totalRecords
		}

		batch := message.Records[i:end]
		if err := d.insertBatch(message.Schema, batch); err != nil {
			return fmt.Errorf("failed to insert batch: %w", err)
		}

		d.logger.WithFields(logrus.Fields{
			"table":    message.Schema.TableName,
			"inserted": end,
			"total":    totalRecords,
		}).Debug("Inserted batch")
	}

	d.logger.WithFields(logrus.Fields{
		"table":   message.Schema.TableName,
		"records": totalRecords,
	}).Info("Successfully inserted all records")

	return nil
}

func (d *Database) insertBatch(schema *schema.Schema, records []models.TableRecord) error {
	if len(records) == 0 {
		return nil
	}

	// Build INSERT statement
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("INSERT INTO `%s` (", schema.TableName))

	// Add column names
	for i, col := range schema.Columns {
		builder.WriteString(fmt.Sprintf("`%s`", col.Name))
		if i < len(schema.Columns)-1 {
			builder.WriteString(", ")
		}
	}

	builder.WriteString(") VALUES ")

	// Add placeholders for each record
	for i := 0; i < len(records); i++ {
		builder.WriteString("(")
		for j := 0; j < len(schema.Columns); j++ {
			builder.WriteString("?")
			if j < len(schema.Columns)-1 {
				builder.WriteString(", ")
			}
		}
		builder.WriteString(")")
		if i < len(records)-1 {
			builder.WriteString(", ")
		}
	}

	query := builder.String()

	// Prepare values
	var values []interface{}
	for _, record := range records {
		for colIdx, col := range schema.Columns {
			if colIdx >= len(record.Data) {
				values = append(values, nil)
				continue
			}

			value := strings.TrimSpace(record.Data[colIdx])
			if value == "" || value == "-" || value == "N/A" {
				values = append(values, nil)
				continue
			}

			// Convert value based on column type
			convertedValue, err := d.convertValue(value, col.Type)
			if err != nil {
				d.logger.WithError(err).WithFields(logrus.Fields{
					"column": col.Name,
					"value":  value,
					"type":   col.Type,
				}).Warn("Failed to convert value, using NULL")
				values = append(values, nil)
			} else {
				values = append(values, convertedValue)
			}
		}
	}

	// Execute insert
	_, err := d.db.Exec(query, values...)
	if err != nil {
		return fmt.Errorf("failed to execute insert: %w", err)
	}

	return nil
}

func (d *Database) convertValue(value string, dataType schema.DataType) (interface{}, error) {
	// Clean numeric values
	cleanValue := value
	cleanValue = strings.ReplaceAll(cleanValue, ",", "")
	cleanValue = strings.ReplaceAll(cleanValue, " ", "")
	cleanValue = strings.ReplaceAll(cleanValue, "$", "")
	cleanValue = strings.ReplaceAll(cleanValue, "€", "")
	cleanValue = strings.ReplaceAll(cleanValue, "£", "")
	cleanValue = strings.ReplaceAll(cleanValue, "%", "")

	switch dataType {
	case schema.TypeInt, schema.TypeBigInt:
		// Try to parse as integer
		var result int64
		_, err := fmt.Sscanf(cleanValue, "%d", &result)
		if err != nil {
			return nil, err
		}
		return result, nil

	case schema.TypeFloat:
		// Try to parse as float
		var result float64
		_, err := fmt.Sscanf(cleanValue, "%f", &result)
		if err != nil {
			return nil, err
		}
		return result, nil

	case schema.TypeDate:
		// Try common date formats
		formats := []string{
			"2006-01-02",
			"02/01/2006",
			"01-02-2006",
			"2006/01/02",
		}
		for _, format := range formats {
			if t, err := time.Parse(format, value); err == nil {
				return t.Format("2006-01-02"), nil
			}
		}
		return nil, fmt.Errorf("unable to parse date: %s", value)

	case schema.TypeTimestamp:
		// Try common timestamp formats
		formats := []string{
			"2006-01-02 15:04:05",
			"2006-01-02T15:04:05",
			"02/01/2006 15:04:05",
		}
		for _, format := range formats {
			if t, err := time.Parse(format, value); err == nil {
				return t.Format("2006-01-02 15:04:05"), nil
			}
		}
		return nil, fmt.Errorf("unable to parse timestamp: %s", value)

	default:
		// VARCHAR and TEXT
		return value, nil
	}
}

// Close closes the database connection
func (d *Database) Close() error {
	d.logger.Info("Closing database connection")
	return d.db.Close()
}
