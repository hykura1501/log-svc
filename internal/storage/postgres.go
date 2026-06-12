package storage

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hykura/log-svc/internal/model"
	"github.com/hykura/log-svc/internal/stats"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, databaseURL string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

func (s *PostgresStore) Close() {
	s.pool.Close()
}

func (s *PostgresStore) InsertProcessedBatch(ctx context.Context, messages []model.KafkaMessageID, logs []model.KafkaAccessLog) (int64, error) {
	if len(messages) == 0 {
		return 0, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	insertedLogs, err := insertProcessedBatch(ctx, tx, buildProcessedBatchArgs(messages, logs))
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit transaction: %w", err)
	}

	return insertedLogs, nil
}

func (s *PostgresStore) InsertProcessedBatchWithRetry(
	ctx context.Context,
	messages []model.KafkaMessageID,
	logs []model.KafkaAccessLog,
	maxRetries int,
	baseDelay time.Duration,
	collector *stats.Collector,
) (int64, error) {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			delay := baseDelay * time.Duration(1<<(attempt-1))
			collector.IncrRetry()
			slog.Warn("processed batch insert retry",
				"attempt", attempt,
				"max_retries", maxRetries,
				"delay", delay,
				"messages", len(messages),
				"valid_logs", len(logs),
				"error", lastErr,
			)
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(delay):
			}
		}

		inserted, err := s.InsertProcessedBatch(ctx, messages, logs)
		if err != nil {
			lastErr = err
			continue
		}
		return inserted, nil
	}
	return 0, fmt.Errorf("insert processed batch failed after %d retries: %w", maxRetries, lastErr)
}

type processedBatchArgs struct {
	messageTopics     []string
	messagePartitions []int32
	messageOffsets    []int64
	logTopics         []string
	logPartitions     []int32
	logOffsets        []int64
	logTimestamps     []time.Time
	logIPs            []string
	logMethods        []string
	logPaths          []string
	logStatuses       []int32
}

func buildProcessedBatchArgs(messages []model.KafkaMessageID, logs []model.KafkaAccessLog) processedBatchArgs {
	args := processedBatchArgs{
		messageTopics:     make([]string, 0, len(messages)),
		messagePartitions: make([]int32, 0, len(messages)),
		messageOffsets:    make([]int64, 0, len(messages)),
		logTopics:         make([]string, 0, len(logs)),
		logPartitions:     make([]int32, 0, len(logs)),
		logOffsets:        make([]int64, 0, len(logs)),
		logTimestamps:     make([]time.Time, 0, len(logs)),
		logIPs:            make([]string, 0, len(logs)),
		logMethods:        make([]string, 0, len(logs)),
		logPaths:          make([]string, 0, len(logs)),
		logStatuses:       make([]int32, 0, len(logs)),
	}

	for _, message := range messages {
		args.messageTopics = append(args.messageTopics, message.Topic)
		args.messagePartitions = append(args.messagePartitions, int32(message.Partition))
		args.messageOffsets = append(args.messageOffsets, message.Offset)
	}

	for _, log := range logs {
		args.logTopics = append(args.logTopics, log.Topic)
		args.logPartitions = append(args.logPartitions, int32(log.Partition))
		args.logOffsets = append(args.logOffsets, log.Offset)
		args.logTimestamps = append(args.logTimestamps, log.Timestamp)
		args.logIPs = append(args.logIPs, log.IP)
		args.logMethods = append(args.logMethods, log.Method)
		args.logPaths = append(args.logPaths, log.Path)
		args.logStatuses = append(args.logStatuses, int32(log.Status))
	}

	return args
}

func insertProcessedBatch(ctx context.Context, tx pgx.Tx, args processedBatchArgs) (int64, error) {
	var inserted int64
	err := tx.QueryRow(ctx, `
		WITH input_messages AS (
			SELECT DISTINCT
				topic AS kafka_topic,
				partition AS kafka_partition,
				offset_value AS kafka_offset
			FROM unnest($1::text[], $2::int[], $3::bigint[]) AS message(topic, partition, offset_value)
		),
		new_messages AS (
			INSERT INTO processed_kafka_messages (
				kafka_topic,
				kafka_partition,
				kafka_offset
			)
			SELECT
				kafka_topic,
				kafka_partition,
				kafka_offset
			FROM input_messages
			ON CONFLICT DO NOTHING
			RETURNING kafka_topic, kafka_partition, kafka_offset
		),
		input_logs_raw AS (
			SELECT
				topic AS kafka_topic,
				partition AS kafka_partition,
				offset_value AS kafka_offset,
				log_timestamp,
				ip,
				method,
				path,
				status
			FROM unnest(
				$4::text[],
				$5::int[],
				$6::bigint[],
				$7::timestamptz[],
				$8::text[],
				$9::text[],
				$10::text[],
				$11::int[]
			) AS log(topic, partition, offset_value, log_timestamp, ip, method, path, status)
		),
		input_logs AS (
			SELECT DISTINCT ON (kafka_topic, kafka_partition, kafka_offset)
				kafka_topic,
				kafka_partition,
				kafka_offset,
				log_timestamp,
				ip,
				method,
				path,
				status
			FROM input_logs_raw
		),
		inserted_logs AS (
			INSERT INTO access_logs (
				timestamp,
				ip,
				method,
				path,
				status
			)
			SELECT
				logs.log_timestamp,
				logs.ip::inet,
				logs.method,
				logs.path,
				logs.status::smallint
			FROM input_logs logs
			JOIN new_messages messages
			  ON messages.kafka_topic = logs.kafka_topic
			 AND messages.kafka_partition = logs.kafka_partition
			 AND messages.kafka_offset = logs.kafka_offset
			RETURNING 1
		)
		SELECT COUNT(*) FROM inserted_logs
	`,
		args.messageTopics,
		args.messagePartitions,
		args.messageOffsets,
		args.logTopics,
		args.logPartitions,
		args.logOffsets,
		args.logTimestamps,
		args.logIPs,
		args.logMethods,
		args.logPaths,
		args.logStatuses,
	).Scan(&inserted)
	if err != nil {
		return 0, fmt.Errorf("insert processed batch: %w", err)
	}
	return inserted, nil
}
