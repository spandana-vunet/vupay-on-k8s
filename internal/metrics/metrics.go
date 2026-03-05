package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// KafkaMessagesConsumed tracks total Kafka messages consumed, labeled by topic.
	KafkaMessagesConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_messages_consumed_total",
		Help: "Total number of Kafka messages consumed.",
	}, []string{"topic"})

	// ESDocumentsIndexed tracks total documents successfully indexed, labeled by alias.
	ESDocumentsIndexed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "es_documents_indexed_total",
		Help: "Total number of documents indexed into Elasticsearch.",
	}, []string{"alias"})

	// ESBulkFailures tracks total bulk indexing failures.
	ESBulkFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "es_bulk_failures_total",
		Help: "Total number of Elasticsearch bulk indexing failures.",
	})

	// TransformFailures tracks total transformation failures, labeled by topic.
	TransformFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "transform_failures_total",
		Help: "Total number of message transformation failures.",
	}, []string{"topic"})
)
