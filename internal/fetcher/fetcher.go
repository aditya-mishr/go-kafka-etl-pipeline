package fetcher

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"html-table-kafka/internal/config"

	"github.com/sirupsen/logrus"
)

type Fetcher struct {
	client *http.Client
	config config.ServerConfig
	logger *logrus.Logger
}

func New(cfg config.ServerConfig, logger *logrus.Logger) *Fetcher {
	return &Fetcher{
		client: &http.Client{
			Timeout: cfg.Timeout,
		},
		config: cfg,
		logger: logger,
	}
}

// Fetch retrieves HTML content from the configured URL with retry logic
func (f *Fetcher) Fetch(ctx context.Context) ([]byte, error) {
	var lastErr error

	for attempt := 0; attempt <= f.config.MaxRetries; attempt++ {
		if attempt > 0 {
			f.logger.WithFields(logrus.Fields{
				"attempt": attempt,
				"url":     f.config.URL,
			}).Info("Retrying fetch")

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(f.config.RetryDelay):
			}
		}

		data, err := f.fetchOnce(ctx)
		if err == nil {
			f.logger.WithFields(logrus.Fields{
				"url":   f.config.URL,
				"bytes": len(data),
			}).Info("Successfully fetched data")
			return data, nil
		}

		lastErr = err
		f.logger.WithError(err).WithFields(logrus.Fields{
			"attempt": attempt + 1,
			"url":     f.config.URL,
		}).Warn("Fetch attempt failed")
	}

	return nil, fmt.Errorf("failed after %d attempts: %w", f.config.MaxRetries+1, lastErr)
}

func (f *Fetcher) fetchOnce(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.config.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Set user agent to avoid being blocked
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; TableExtractor/1.0)")

	resp, err := f.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	return data, nil
}
