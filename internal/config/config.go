package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configuration for the service.
type Config struct {
	// Kafka
	KafkaBrokers  []string
	KafkaGroupID  string
	KafkaTopics   []string
	KafkaUsername string
	KafkaPassword string

	// Elasticsearch
	ElasticURL      string
	ElasticUsername string
	ElasticPassword string
	ESBulkSize      int
	ESFlushInterval time.Duration
	ESNumWorkers    int

	// Service
	ServicePort string
}

// TopicAlias maps a Kafka topic name to its target Elasticsearch alias.
var TopicAlias = map[string]string{
	"vunet-rum-traces-input":            "vunet-rum-trace",
	"rum-logs-input":       "vunet-rum-logs",
	"session-replay-input": "vunet-rum-session",
}

// Load reads configuration from environment variables.
func Load() (*Config, error) {
	brokersRaw := getEnv("KAFKA_BROKERS", "10.1.92.125:9092")
	brokers := strings.Split(brokersRaw, ",")

	topicsRaw := getEnv("KAFKA_TOPICS", "vunet-rum-traces-input,rum-logs-input,session-replay-input")
	topics := strings.Split(topicsRaw, ",")

	bulkSize, err := strconv.Atoi(getEnv("ES_BULK_SIZE", "524288")) // ~512KB default
	if err != nil {
		return nil, fmt.Errorf("invalid ES_BULK_SIZE: %w", err)
	}

	flushIntervalStr := getEnv("ES_FLUSH_INTERVAL", "5s")
	flushInterval, err := time.ParseDuration(flushIntervalStr)
	if err != nil {
		return nil, fmt.Errorf("invalid ES_FLUSH_INTERVAL: %w", err)
	}

	numWorkers, err := strconv.Atoi(getEnv("ES_NUM_WORKERS", "4"))
	if err != nil {
		return nil, fmt.Errorf("invalid ES_NUM_WORKERS: %w", err)
	}

	elasticPassword := getEnv("ELASTIC_PASSWORD", "")
	if elasticPassword == "" {
		return nil, fmt.Errorf("ELASTIC_PASSWORD is required")
	}

	return &Config{
		KafkaBrokers:    trim(brokers),
		KafkaGroupID:    getEnv("KAFKA_GROUP_ID", "rum-es-ingestor"),
		KafkaTopics:     trim(topics),
		KafkaUsername:   getEnv("KAFKA_USERNAME", ""),
		KafkaPassword:   getEnv("KAFKA_PASSWORD", ""),
		ElasticURL:      getEnv("ELASTIC_URL", "http://10.1.93.9:9200"),
		ElasticUsername: getEnv("ELASTIC_USERNAME", "elastic"),
		ElasticPassword: elasticPassword,
		ESBulkSize:      bulkSize,
		ESFlushInterval: flushInterval,
		ESNumWorkers:    numWorkers,
		ServicePort:     getEnv("SERVICE_PORT", "8080"),
	}, nil
}

func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func trim(ss []string) []string {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}
