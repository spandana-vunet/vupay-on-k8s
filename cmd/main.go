package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vunet/rum-es-ingestor/internal/config"
	"github.com/vunet/rum-es-ingestor/internal/elastic"
	"github.com/vunet/rum-es-ingestor/internal/kafka"
	_ "github.com/vunet/rum-es-ingestor/internal/metrics" // register Prometheus metrics
)

func main() {
	// Structured JSON logging
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	// ── 0. Load .env file (if present) ──────────────────────────────────────
	if err := godotenv.Load(); err == nil {
		slog.Info("loaded configuration from .env file")
	} else {
		slog.Info("no .env file found, using environment variables")
	}

	// ── 1. Load Config ──────────────────────────────────────────────────────
	cfg, err := config.Load()
	if err != nil {
		slog.Error("config error", "error", err)
		os.Exit(1)
	}

	slog.Info("service starting",
		"kafka_brokers", cfg.KafkaBrokers,
		"kafka_group_id", cfg.KafkaGroupID,
		"kafka_topics", cfg.KafkaTopics,
		"elastic_url", cfg.ElasticURL,
		"es_bulk_size", cfg.ESBulkSize,
		"es_flush_interval", cfg.ESFlushInterval,
		"es_num_workers", cfg.ESNumWorkers,
		"service_port", cfg.ServicePort,
	)

	// ── 2. Init Prometheus Metrics HTTP Server ───────────────────────────────
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	httpServer := &http.Server{
		Addr:    ":" + cfg.ServicePort,
		Handler: mux,
	}
	go func() {
		slog.Info("metrics server listening", "port", cfg.ServicePort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("metrics server error", "error", err)
		}
	}()

	// ── 3. Init Elasticsearch Client ─────────────────────────────────────────
	esClient, err := elastic.New(cfg)
	if err != nil {
		slog.Error("elasticsearch init failed", "error", err)
		os.Exit(1)
	}

	// ── 4. Validate Aliases (fast-fail if any missing) ───────────────────────
	startupCtx, startupCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer startupCancel()

	if err := elastic.ValidateAliases(startupCtx, esClient.ESClient()); err != nil {
		slog.Error("alias validation failed — cannot start", "error", err)
		os.Exit(1)
	}
	slog.Info("all required Elasticsearch aliases validated")

	// ── 5. Start Kafka Consumer ──────────────────────────────────────────────
	runCtx, runCancel := context.WithCancel(context.Background())
	consumer := kafka.New(cfg, esClient)
	consumer.Start(runCtx)
	slog.Info("kafka consumers started")

	// ── 6. Wait for SIGTERM / SIGINT ─────────────────────────────────────────
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigCh
	slog.Info("received signal, shutting down", "signal", sig)

	// ── 7. Graceful Shutdown ─────────────────────────────────────────────────
	// Step 1: Stop consuming (cancel reader contexts, wait goroutines)
	runCancel()
	consumer.Stop()

	// Step 2: Close Kafka readers
	consumer.Close()

	// Step 3: Flush BulkIndexer and commit remaining offsets (via callbacks)
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer flushCancel()
	if err := esClient.Close(flushCtx); err != nil {
		slog.Error("bulk indexer flush error", "error", err)
	}

	// Step 4: Shutdown metrics server
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = httpServer.Shutdown(shutCtx)

	slog.Info("shutdown complete")
}
