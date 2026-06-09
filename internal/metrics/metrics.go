package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// (п.10.1 ТЗ): Новые метрики
var (
	RecordsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "history_records_total",
		Help: "The total number of barcode records stored",
	})

	KafkaMessagesProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "history_kafka_messages_processed",
		Help: "The total number of processed Kafka messages",
	}, []string{"topic"})

	KafkaErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "history_kafka_errors_total",
		Help: "The total number of Kafka processing errors",
	}, []string{"topic"})

	CleanupDeleted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "history_cleanup_deleted",
		Help: "The total number of records deleted by cleanup job",
	})

	SearchDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "history_search_duration_seconds",
		Help:    "Duration of search operations",
		Buckets: prometheus.DefBuckets,
	})

	DLQMessagesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "history_dlq_messages_total",
		Help: "The total number of messages sent to DLQ",
	})

	DLQRetriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "history_dlq_retries_total",
		Help: "The total number of DLQ reprocess attempts",
	})
)
