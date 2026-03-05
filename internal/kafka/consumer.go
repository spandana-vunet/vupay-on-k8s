package kafka

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/vunet/rum-es-ingestor/internal/config"
	"github.com/vunet/rum-es-ingestor/internal/elastic"
	"github.com/vunet/rum-es-ingestor/internal/metrics"
	"github.com/vunet/rum-es-ingestor/internal/transform"
)

// Consumer holds all per-topic readers.
type Consumer struct {
	readers   []*kafkago.Reader
	esClient  *elastic.Client
	cfg       *config.Config
	wg        sync.WaitGroup
	cancelFns []context.CancelFunc
}

// New creates a Consumer with one kafka-go Reader per topic.
func New(cfg *config.Config, esClient *elastic.Client) *Consumer {
	readers := make([]*kafkago.Reader, 0, len(cfg.KafkaTopics))

	for _, topic := range cfg.KafkaTopics {
		r := kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:        cfg.KafkaBrokers,
			GroupID:        cfg.KafkaGroupID,
			Topic:          topic,
			MinBytes:       10e3,                // 10 KB
			MaxBytes:       10e6,                // 10 MB
			MaxWait:        time.Second,         // max time to wait for new messages
			CommitInterval: 0,                   // manual commit — we control this
			StartOffset:    kafkago.FirstOffset, // on first run (no committed offset), start from beginning
		})
		readers = append(readers, r)
		slog.Info("kafka reader configured", "topic", topic, "brokers", cfg.KafkaBrokers)
	}

	return &Consumer{
		readers:  readers,
		esClient: esClient,
		cfg:      cfg,
	}
}

// Start spawns one goroutine per topic reader and begins consuming.
func (c *Consumer) Start(ctx context.Context) {
	for i, reader := range c.readers {
		topic := c.cfg.KafkaTopics[i]
		readerCtx, cancel := context.WithCancel(ctx)
		c.cancelFns = append(c.cancelFns, cancel)

		c.wg.Add(1)
		go func(r *kafkago.Reader, topic string, ctx context.Context) {
			defer c.wg.Done()
			c.consumeTopic(ctx, r, topic)
		}(reader, topic, readerCtx)
	}
}

// consumeTopic is the main loop for a single topic.
func (c *Consumer) consumeTopic(ctx context.Context, r *kafkago.Reader, topic string) {
	alias, ok := config.TopicAlias[topic]
	if !ok {
		slog.Error("no alias configured for topic", "topic", topic)
		return
	}

	slog.Info("starting consumer loop", "topic", topic, "alias", alias)

	for {
		// FetchMessage does NOT commit automatically (CommitInterval=0).
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				slog.Info("consumer stopped", "topic", topic)
				return
			}
			slog.Error("fetch message error", "topic", topic, "error", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		metrics.KafkaMessagesConsumed.WithLabelValues(topic).Inc()

		// Transform message.
		doc, err := transform.Transform(topic, msg.Partition, msg.Offset, msg.Value)
		if err != nil {
			slog.Error("transform failed", "topic", topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
			metrics.TransformFailures.WithLabelValues(topic).Inc()
			// Bad message: commit and skip to avoid poison-pill infinite loop.
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		// Add to BulkIndexer.
		// Capture msg in closure for the callbacks.
		captured := msg
		err = c.esClient.IndexDoc(
			ctx,
			alias,
			doc,
			// onSuccess: commit Kafka offset only after ES confirms.
			func() {
				commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if commitErr := r.CommitMessages(commitCtx, captured); commitErr != nil {
					slog.Error("kafka commit failed", "topic", topic, "offset", captured.Offset, "error", commitErr)
				}
			},
			// onFailure: do NOT commit — message will be replayed.
			func(err error) {
				slog.Error("es indexing failed — offset not committed",
					"topic", topic, "offset", captured.Offset, "error", err)
			},
		)
		if err != nil {
			slog.Error("add to bulk indexer failed", "topic", topic, "error", err)
		}
	}
}

// Stop cancels all reader contexts and waits for goroutines to finish.
func (c *Consumer) Stop() {
	slog.Info("stopping kafka consumers")
	for _, fn := range c.cancelFns {
		fn()
	}
	c.wg.Wait()
	slog.Info("all consumers stopped")
}

// Close closes all underlying kafka readers.
func (c *Consumer) Close() {
	for i, r := range c.readers {
		if err := r.Close(); err != nil {
			slog.Error("error closing kafka reader", "topic", c.cfg.KafkaTopics[i], "error", err)
		}
	}
}
