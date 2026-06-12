package config

import (
	"flag"
	"os"
	"strconv"
	"time"
)

type ProducerConfig struct {
	KafkaBrokers    string
	KafkaTopic      string
	KafkaPartitions int
	TPS             int
	Duration        time.Duration
	Workers         int
}

type ConsumerConfig struct {
	KafkaBrokers    string
	KafkaTopic      string
	KafkaPartitions int
	KafkaGroupID    string
	DatabaseURL     string
	BatchSize       int
	BatchTimeout    time.Duration
	MaxRetries      int
	RetryBaseDelay  time.Duration
	StatsInterval   time.Duration
	ShutdownTimeout time.Duration
}

func LoadProducerConfig() ProducerConfig {
	cfg := ProducerConfig{
		KafkaBrokers:    envOr("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopic:      envOr("KAFKA_TOPIC", "logs"),
		KafkaPartitions: envIntOr("KAFKA_PARTITIONS", 3),
		TPS:             envIntOr("TPS", 5000),
		Duration:        envDurationOr("DURATION", 30),
		Workers:         envIntOr("PRODUCER_WORKERS", 50),
	}

	flag.StringVar(&cfg.KafkaBrokers, "kafka-brokers", cfg.KafkaBrokers, "Comma-separated Kafka brokers")
	flag.StringVar(&cfg.KafkaTopic, "kafka-topic", cfg.KafkaTopic, "Kafka topic for logs")
	flag.IntVar(&cfg.KafkaPartitions, "kafka-partitions", cfg.KafkaPartitions, "Kafka topic partitions to create when missing")
	flag.IntVar(&cfg.TPS, "tps", cfg.TPS, "Target logs per second")
	flag.DurationVar(&cfg.Duration, "duration", cfg.Duration, "Run duration (0 = forever)")
	flag.IntVar(&cfg.Workers, "workers", cfg.Workers, "Concurrent producer workers")
	flag.Parse()

	return cfg
}

func LoadConsumerConfig() ConsumerConfig {
	cfg := ConsumerConfig{
		KafkaBrokers:    envOr("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopic:      envOr("KAFKA_TOPIC", "logs"),
		KafkaPartitions: envIntOr("KAFKA_PARTITIONS", 3),
		KafkaGroupID:    envOr("KAFKA_GROUP_ID", "log-svc-consumer"),
		DatabaseURL:     envOr("DATABASE_URL", "postgres://logs:logs@localhost:5432/logs?sslmode=disable"),
		BatchSize:       envIntOr("BATCH_SIZE", 1_000),
		BatchTimeout:    envDurationOr("BATCH_TIMEOUT", 100*time.Millisecond),
		MaxRetries:      envIntOr("MAX_RETRIES", 3),
		RetryBaseDelay:  envDurationOr("RETRY_BASE_DELAY", 100*time.Millisecond),
		StatsInterval:   envDurationOr("STATS_INTERVAL", 5*time.Second),
		ShutdownTimeout: envDurationOr("SHUTDOWN_TIMEOUT", 30*time.Second),
	}

	flag.StringVar(&cfg.KafkaBrokers, "kafka-brokers", cfg.KafkaBrokers, "Comma-separated Kafka brokers")
	flag.StringVar(&cfg.KafkaTopic, "kafka-topic", cfg.KafkaTopic, "Kafka topic for logs")
	flag.IntVar(&cfg.KafkaPartitions, "kafka-partitions", cfg.KafkaPartitions, "Kafka topic partitions to create when missing")
	flag.StringVar(&cfg.KafkaGroupID, "kafka-group", cfg.KafkaGroupID, "Kafka consumer group ID")
	flag.StringVar(&cfg.DatabaseURL, "database-url", cfg.DatabaseURL, "PostgreSQL connection string")
	flag.IntVar(&cfg.BatchSize, "batch-size", cfg.BatchSize, "Max logs per DB batch")
	flag.DurationVar(&cfg.BatchTimeout, "batch-timeout", cfg.BatchTimeout, "Max wait before flushing a partial batch")
	flag.IntVar(&cfg.MaxRetries, "max-retries", cfg.MaxRetries, "Max DB insert retries")
	flag.DurationVar(&cfg.RetryBaseDelay, "retry-base-delay", cfg.RetryBaseDelay, "Base delay for exponential backoff")
	flag.DurationVar(&cfg.StatsInterval, "stats-interval", cfg.StatsInterval, "Stats log interval")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "Graceful shutdown timeout")
	flag.Parse()

	return cfg
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
