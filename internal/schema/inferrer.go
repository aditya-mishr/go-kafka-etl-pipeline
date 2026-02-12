package schema

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"html-table-kafka/internal/config"
	"html-table-kafka/internal/parser"

	"github.com/sirupsen/logrus"
)

type DataType string

const (
	TypeInt       DataType = "INT"
	TypeBigInt    DataType = "BIGINT"
	TypeFloat     DataType = "FLOAT"
	TypeDate      DataType = "DATE"
	TypeTimestamp DataType = "TIMESTAMP"
	TypeVarchar   DataType = "VARCHAR"
	TypeText      DataType = "TEXT"
)

type Column struct {
	Name     string
	Type     DataType
	Length   int
	Nullable bool
}

type Schema struct {
	TableName string
	Columns   []Column
}

type Inferrer struct {
	config      config.InferenceConfig
	logger      *logrus.Logger
	dateFormats []string
}

func NewInferrer(cfg config.InferenceConfig, logger *logrus.Logger) *Inferrer {
	return &Inferrer{
		config:      cfg,
		logger:      logger,
		dateFormats: cfg.DateFormats,
	}
}

// InferSchema analyzes table data and infers column types
func (i *Inferrer) InferSchema(table parser.Table, tableName string) (*Schema, error) {
	if len(table.Headers) == 0 {
		return nil, fmt.Errorf("table has no headers")
	}

	schema := &Schema{
		TableName: tableName,
		Columns:   make([]Column, len(table.Headers)),
	}

	// Determine sample size
	sampleSize := i.config.SampleSize
	if len(table.Rows) < sampleSize {
		sampleSize = len(table.Rows)
	}

	// Infer type for each column
	for colIdx, header := range table.Headers {
		columnName := i.sanitizeColumnName(header)
		dataType, length := i.inferColumnType(table.Rows, colIdx, sampleSize)

		schema.Columns[colIdx] = Column{
			Name:     columnName,
			Type:     dataType,
			Length:   length,
			Nullable: true,
		}

		i.logger.WithFields(logrus.Fields{
			"column": columnName,
			"type":   dataType,
			"length": length,
		}).Debug("Inferred column type")
	}

	return schema, nil
}

func (i *Inferrer) inferColumnType(rows [][]string, colIdx int, sampleSize int) (DataType, int) {
	if colIdx >= len(rows[0]) {
		return TypeVarchar, 255
	}

	var (
		hasInt       = true
		hasBigInt    = false
		hasFloat     = true
		hasDate      = true
		maxLength    = 0
		emptyCount   = 0
		numericRegex = regexp.MustCompile(`^-?\d+$`)
		floatRegex   = regexp.MustCompile(`^-?\d+\.?\d*$`)
	)

	for rowIdx := 0; rowIdx < sampleSize && rowIdx < len(rows); rowIdx++ {
		if colIdx >= len(rows[rowIdx]) {
			continue
		}

		value := strings.TrimSpace(rows[rowIdx][colIdx])

		if value == "" || value == "-" || value == "N/A" {
			emptyCount++
			continue
		}

		// Remove common formatting characters
		cleanValue := i.cleanNumericValue(value)

		// Track max length
		if len(value) > maxLength {
			maxLength = len(value)
		}

		// Check for integer
		if hasInt {
			if numericRegex.MatchString(cleanValue) {
				if num, err := strconv.ParseInt(cleanValue, 10, 64); err == nil {
					if num > 2147483647 || num < -2147483648 {
						hasBigInt = true
					}
				} else {
					hasInt = false
				}
			} else {
				hasInt = false
			}
		}

		// Check for float
		if hasFloat && !hasInt {
			if !floatRegex.MatchString(cleanValue) {
				hasFloat = false
			} else {
				if _, err := strconv.ParseFloat(cleanValue, 64); err != nil {
					hasFloat = false
				}
			}
		}

		// Check for date/timestamp
		if hasDate {
			if !i.isDate(value) {
				hasDate = false
			}
		}
	}

	// Determine final type
	if hasInt {
		if hasBigInt {
			return TypeBigInt, 0
		}
		return TypeInt, 0
	}

	if hasFloat {
		return TypeFloat, 0
	}

	if hasDate {
		// Check if it includes time component
		for rowIdx := 0; rowIdx < sampleSize && rowIdx < len(rows); rowIdx++ {
			if colIdx < len(rows[rowIdx]) {
				value := strings.TrimSpace(rows[rowIdx][colIdx])
				if strings.Contains(value, ":") {
					return TypeTimestamp, 0
				}
			}
		}
		return TypeDate, 0
	}

	// Default to VARCHAR or TEXT
	if maxLength > 255 {
		return TypeText, 0
	}

	// Add some buffer to varchar length
	varcharLength := maxLength + 50
	if varcharLength > 255 {
		varcharLength = 255
	}
	if varcharLength < 50 {
		varcharLength = 50
	}

	return TypeVarchar, varcharLength
}

func (i *Inferrer) cleanNumericValue(value string) string {
	// Remove common thousand separators and currency symbols
	value = strings.ReplaceAll(value, ",", "")
	value = strings.ReplaceAll(value, " ", "")
	value = strings.ReplaceAll(value, "$", "")
	value = strings.ReplaceAll(value, "€", "")
	value = strings.ReplaceAll(value, "£", "")
	value = strings.ReplaceAll(value, "%", "")
	return value
}

func (i *Inferrer) isDate(value string) bool {
	for _, format := range i.dateFormats {
		if _, err := time.Parse(format, value); err == nil {
			return true
		}
	}
	return false
}

func (i *Inferrer) sanitizeColumnName(name string) string {
	// Replace spaces and special characters with underscores
	reg := regexp.MustCompile(`[^a-zA-Z0-9_]`)
	sanitized := reg.ReplaceAllString(name, "_")

	// Remove consecutive underscores
	for strings.Contains(sanitized, "__") {
		sanitized = strings.ReplaceAll(sanitized, "__", "_")
	}

	// Trim underscores from start and end
	sanitized = strings.Trim(sanitized, "_")

	// Ensure it starts with a letter
	if len(sanitized) > 0 && !regexp.MustCompile(`^[a-zA-Z]`).MatchString(sanitized) {
		sanitized = "col_" + sanitized
	}

	// Convert to lowercase
	sanitized = strings.ToLower(sanitized)

	// Ensure not empty
	if sanitized == "" {
		sanitized = "column"
	}

	return sanitized
}

// GenerateCreateTableSQL generates SQL for creating a table
func (s *Schema) GenerateCreateTableSQL() string {
	var builder strings.Builder

	builder.WriteString(fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` (\n", s.TableName))
	builder.WriteString("  `id` BIGINT AUTO_INCREMENT PRIMARY KEY,\n")

	for i, col := range s.Columns {
		builder.WriteString(fmt.Sprintf("  `%s` ", col.Name))

		switch col.Type {
		case TypeInt:
			builder.WriteString("INT")
		case TypeBigInt:
			builder.WriteString("BIGINT")
		case TypeFloat:
			builder.WriteString("DOUBLE")
		case TypeDate:
			builder.WriteString("DATE")
		case TypeTimestamp:
			builder.WriteString("DATETIME")
		case TypeVarchar:
			builder.WriteString(fmt.Sprintf("VARCHAR(%d)", col.Length))
		case TypeText:
			builder.WriteString("TEXT")
		}

		if col.Nullable {
			builder.WriteString(" NULL")
		} else {
			builder.WriteString(" NOT NULL")
		}

		if i < len(s.Columns)-1 {
			builder.WriteString(",\n")
		} else {
			builder.WriteString("\n")
		}
	}

	builder.WriteString(") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;")

	return builder.String()
}
