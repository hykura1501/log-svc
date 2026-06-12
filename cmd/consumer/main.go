package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hykura/log-svc/internal/config"
	"github.com/hykura/log-svc/internal/kafkautil"
	"github.com/hykura/log-svc/internal/model"
	"github.com/hykura/log-svc/internal/stats"
	"github.com/hykura/log-svc/internal/storage"
	"github.com/segmentio/kafka-go"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg := config.LoadConsumerConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := storage.NewPostgresStore(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("failed to connect postgres", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	brokers := kafkautil.SplitCSV(cfg.KafkaBrokers)
	if err := kafkautil.EnsureTopic(ctx, brokers, cfg.KafkaTopic, cfg.KafkaPartitions, 1); err != nil {
		slog.Error("failed to ensure kafka topic", "error", err)
		os.Exit(1)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        cfg.KafkaGroupID,
		Topic:          cfg.KafkaTopic,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
		StartOffset:    kafka.FirstOffset,
	})
	defer reader.Close()

	collector := stats.New()

	slog.Info("kafka consumer starting",
		"kafka_brokers", cfg.KafkaBrokers,
		"kafka_topic", cfg.KafkaTopic,
		"kafka_partitions", cfg.KafkaPartitions,
		"kafka_group", cfg.KafkaGroupID,
		"batch_size", cfg.BatchSize,
		"batch_timeout", cfg.BatchTimeout,
	)

	go reportStats(ctx, collector, cfg.StatsInterval)

	if err := consume(ctx, cfg, reader, store, collector); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("consumer stopped with error", "error", err)
		os.Exit(1)
	}
}

func consume(
	ctx context.Context,
	cfg config.ConsumerConfig,
	reader *kafka.Reader,
	store *storage.PostgresStore,
	collector *stats.Collector,
) error {
	logs := make([]model.KafkaAccessLog, 0, cfg.BatchSize)
	messageIDs := make([]model.KafkaMessageID, 0, cfg.BatchSize)
	messages := make([]kafka.Message, 0, cfg.BatchSize)
	lastFlush := time.Now()

	for {
		fetchCtx := ctx
		var cancel context.CancelFunc

		if len(messages) > 0 {
			wait := cfg.BatchTimeout - time.Since(lastFlush)
			if wait <= 0 {
				if err := flushBatch(context.Background(), cfg, reader, store, collector, &logs, &messageIDs, &messages); err != nil {
					slog.Error("flush batch failed", "error", err, "messages", len(messages), "valid_logs", len(logs))
					sleepOrDone(ctx, time.Second)
				}
				lastFlush = time.Now()
				continue
			}

			fetchCtx, cancel = context.WithTimeout(ctx, wait)
		}

		message, err := reader.FetchMessage(fetchCtx)
		if cancel != nil {
			cancel()
		}

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				if err := flushBatch(context.Background(), cfg, reader, store, collector, &logs, &messageIDs, &messages); err != nil {
					slog.Error("flush batch failed", "error", err, "messages", len(messages), "valid_logs", len(logs))
					sleepOrDone(ctx, time.Second)
				}
				lastFlush = time.Now()
				continue
			}
			if errors.Is(err, context.Canceled) {
				break
			}

			slog.Error("fetch kafka message failed", "error", err)
			sleepOrDone(ctx, time.Second)
			continue
		}

		if len(messages) == 0 {
			lastFlush = time.Now()
		}

		collector.IncrReceived()
		messages = append(messages, message)
		messageID := model.KafkaMessageID{
			Topic:     message.Topic,
			Partition: message.Partition,
			Offset:    message.Offset,
		}
		messageIDs = append(messageIDs, messageID)

		logEntry, err := parseKafkaLog(message.Value)
		if err != nil {
			collector.IncrRejected()
			slog.Warn("invalid kafka log",
				"topic", message.Topic,
				"partition", message.Partition,
				"offset", message.Offset,
				"error", err,
			)
		} else {
			collector.IncrAccepted()
			logs = append(logs, model.KafkaAccessLog{
				KafkaMessageID: messageID,
				AccessLog:      logEntry,
			})
		}

		if len(messages) >= cfg.BatchSize {
			if err := flushBatch(context.Background(), cfg, reader, store, collector, &logs, &messageIDs, &messages); err != nil {
				slog.Error("flush batch failed", "error", err, "messages", len(messages), "valid_logs", len(logs))
				sleepOrDone(ctx, time.Second)
			}
			lastFlush = time.Now()
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	return flushBatch(shutdownCtx, cfg, reader, store, collector, &logs, &messageIDs, &messages)
}

func flushBatch(
	ctx context.Context,
	cfg config.ConsumerConfig,
	reader *kafka.Reader,
	store *storage.PostgresStore,
	collector *stats.Collector,
	logs *[]model.KafkaAccessLog,
	messageIDs *[]model.KafkaMessageID,
	messages *[]kafka.Message,
) error {
	if len(*messages) == 0 {
		return nil
	}

	validCount := len(*logs)
	messageCount := len(*messages)

	insertedCount, err := store.InsertProcessedBatchWithRetry(ctx, *messageIDs, *logs, cfg.MaxRetries, cfg.RetryBaseDelay, collector)
	if err != nil {
		collector.IncrBatchesFailed()
		collector.IncrInsertFailed(int64(validCount))
		return fmt.Errorf("insert postgres batch: %w", err)
	}

	collector.IncrBatchesOK()
	if insertedCount > 0 {
		collector.IncrProcessedN(insertedCount)
		collector.RecordBatchSize(validCount)
	}

	toCommit := append([]kafka.Message(nil), (*messages)...)
	if err := reader.CommitMessages(ctx, toCommit...); err != nil {
		return fmt.Errorf("commit kafka offsets: %w", err)
	}

	*logs = (*logs)[:0]
	*messageIDs = (*messageIDs)[:0]
	*messages = (*messages)[:0]

	collector.SetQueueDepth(0)
	slog.Info("batch flushed", "messages", messageCount, "valid_logs", validCount, "inserted_logs", insertedCount)
	return nil
}

func parseKafkaLog(value []byte) (model.AccessLog, error) {
	var logEntry model.AccessLog
	if err := json.Unmarshal(value, &logEntry); err == nil {
		if logEntry.Timestamp.IsZero() {
			return model.AccessLog{}, fmt.Errorf("missing timestamp")
		}
		return logEntry, nil
	}

	return model.ParseAccessLog(strings.TrimSpace(string(value)))
}

func reportStats(ctx context.Context, collector *stats.Collector, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snap := collector.Snapshot()
			slog.Info("consumer stats",
				"received", snap.Received,
				"accepted", snap.Accepted,
				"rejected", snap.Rejected,
				"processed", snap.Processed,
				"batches_ok", snap.BatchesOK,
				"batches_failed", snap.BatchesFailed,
				"insert_failed", snap.InsertFailed,
				"retry_total", snap.RetryTotal,
				"receive_tps", fmt.Sprintf("%.0f", snap.ReceiveTPS),
				"process_tps", fmt.Sprintf("%.0f", snap.ProcessTPS),
				"reject_rate_pct", fmt.Sprintf("%.2f", snap.RejectRate),
			)
		}
	}
}

func sleepOrDone(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
