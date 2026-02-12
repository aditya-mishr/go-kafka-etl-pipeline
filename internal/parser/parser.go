package parser

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/PuerkitoBio/goquery"
	"github.com/sirupsen/logrus"
)

type Table struct {
	Headers []string
	Rows    [][]string
}

type Parser struct {
	logger *logrus.Logger
}

func New(logger *logrus.Logger) *Parser {
	return &Parser{
		logger: logger,
	}
}

// Parse extracts all tables from HTML content
func (p *Parser) Parse(htmlData []byte) ([]Table, error) {
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(htmlData))
	if err != nil {
		return nil, fmt.Errorf("failed to parse HTML: %w", err)
	}

	var tables []Table

	doc.Find("table").Each(func(i int, tableSelection *goquery.Selection) {
		table := p.parseTable(tableSelection)
		if len(table.Headers) > 0 && len(table.Rows) > 0 {
			tables = append(tables, table)
			p.logger.WithFields(logrus.Fields{
				"table_index": i,
				"columns":     len(table.Headers),
				"rows":        len(table.Rows),
			}).Info("Parsed table")
		}
	})

	if len(tables) == 0 {
		return nil, fmt.Errorf("no valid tables found in HTML")
	}

	return tables, nil
}

func (p *Parser) parseTable(tableSelection *goquery.Selection) Table {
	var table Table

	// Extract headers
	tableSelection.Find("thead tr, tr").First().Find("th, td").Each(func(i int, s *goquery.Selection) {
		header := p.cleanText(s.Text())
		if header != "" {
			table.Headers = append(table.Headers, header)
		}
	})

	// If no headers found in thead, try first row
	if len(table.Headers) == 0 {
		firstRow := tableSelection.Find("tr").First()
		firstRow.Find("th, td").Each(func(i int, s *goquery.Selection) {
			header := p.cleanText(s.Text())
			if header != "" {
				table.Headers = append(table.Headers, header)
			}
		})
	}

	// Extract rows (skip header row)
	rowsProcessed := 0
	tableSelection.Find("tbody tr, tr").Each(func(i int, rowSelection *goquery.Selection) {
		// Skip if this is the header row
		if i == 0 && rowSelection.Find("th").Length() > 0 {
			return
		}

		var row []string
		rowSelection.Find("td, th").Each(func(j int, cellSelection *goquery.Selection) {
			cellText := p.cleanText(cellSelection.Text())
			row = append(row, cellText)
		})

		// Only add rows that have the same number of columns as headers
		if len(row) > 0 && len(row) == len(table.Headers) {
			table.Rows = append(table.Rows, row)
			rowsProcessed++
		}
	})

	return table
}

func (p *Parser) cleanText(text string) string {
	// Remove extra whitespace and newlines
	text = strings.TrimSpace(text)
	text = strings.ReplaceAll(text, "\n", " ")
	text = strings.ReplaceAll(text, "\t", " ")

	// Replace multiple spaces with single space
	for strings.Contains(text, "  ") {
		text = strings.ReplaceAll(text, "  ", " ")
	}

	return text
}

// GetLargestTable returns the table with the most rows
func GetLargestTable(tables []Table) Table {
	if len(tables) == 0 {
		return Table{}
	}

	largest := tables[0]
	for _, table := range tables[1:] {
		if len(table.Rows) > len(largest.Rows) {
			largest = table
		}
	}

	return largest
}
