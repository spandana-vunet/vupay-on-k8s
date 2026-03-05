package elastic

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esutil"
	"github.com/vunet/rum-es-ingestor/internal/config"
	"github.com/vunet/rum-es-ingestor/internal/metrics"
)

// Client wraps the elasticsearch client and bulk indexer.
type Client struct {
	es          *elasticsearch.Client
	bulkIndexer esutil.BulkIndexer
}

// New creates a new Elasticsearch client and BulkIndexer.
func New(cfg *config.Config) (*Client, error) {
	esCfg := elasticsearch.Config{
		Addresses:    []string{cfg.ElasticURL},
		Username:     cfg.ElasticUsername,
		Password:     cfg.ElasticPassword,
		MaxRetries:   3,
		RetryBackoff: func(i int) time.Duration { return time.Duration(i) * 500 * time.Millisecond },
	}

	es, err := elasticsearch.NewClient(esCfg)
	if err != nil {
		return nil, fmt.Errorf("elasticsearch client: %w", err)
	}

	bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Client:        es,
		NumWorkers:    cfg.ESNumWorkers,
		FlushBytes:    cfg.ESBulkSize,
		FlushInterval: cfg.ESFlushInterval,
		// Global error handler for failed items
		OnError: func(ctx context.Context, err error) {
			slog.Error("bulk indexer error", "error", err)
			metrics.ESBulkFailures.Inc()
		},
	})
	if err != nil {
		return nil, fmt.Errorf("bulk indexer: %w", err)
	}

	return &Client{es: es, bulkIndexer: bi}, nil
}

// ESClient returns the underlying ES client (for alias validation, etc.).
func (c *Client) ESClient() *elasticsearch.Client {
	return c.es
}

// IndexDoc adds a document to the bulk indexer targeting the given alias.
// onSuccess is called when the document is successfully indexed (use to commit Kafka offset).
// onFailure is called when all retries fail (offset must NOT be committed).
func (c *Client) IndexDoc(
	ctx context.Context,
	alias string,
	doc map[string]interface{},
	onSuccess func(),
	onFailure func(err error),
) error {
	data, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal doc: %w", err)
	}

	return c.bulkIndexer.Add(ctx, esutil.BulkIndexerItem{
		Action: "index",
		Index:  alias,
		Body:   bytes.NewReader(data),

		OnSuccess: func(ctx context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem) {
			metrics.ESDocumentsIndexed.WithLabelValues(alias).Inc()
			if onSuccess != nil {
				onSuccess()
			}
		},

		OnFailure: func(ctx context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
			if err != nil {
				slog.Error("bulk item failed", "alias", alias, "error", err)
			} else {
				slog.Error("bulk item rejected", "alias", alias,
					"type", res.Error.Type, "reason", res.Error.Reason)
			}
			metrics.ESBulkFailures.Inc()
			if onFailure != nil {
				onFailure(fmt.Errorf("bulk failure: %v — %s: %s", err, res.Error.Type, res.Error.Reason))
			}
		},
	})
}

// Close flushes remaining items and closes the BulkIndexer.
func (c *Client) Close(ctx context.Context) error {
	if err := c.bulkIndexer.Close(ctx); err != nil {
		return fmt.Errorf("bulk indexer close: %w", err)
	}
	stats := c.bulkIndexer.Stats()
	slog.Info("bulk indexer closed",
		"indexed", stats.NumIndexed,
		"failed", stats.NumFailed,
		"requests", stats.NumRequests,
	)
	return nil
}
