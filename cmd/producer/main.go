package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hykura/log-svc/internal/config"
	"github.com/hykura/log-svc/internal/kafkautil"
	"github.com/hykura/log-svc/internal/model"
	"github.com/segmentio/kafka-go"
)

var (
	methods  = []string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	paths    = []string{"/api/users", "/api/orders", "/api/products", "/health", "/api/login", "/api/search"}
	statuses = []int{200, 201, 204, 301, 400, 401, 403, 404, 500, 502}
)

const (
	lateThreshold       = time.Millisecond
	producerBatchWindow = 20 * time.Millisecond
	maxProducerBatch    = 1000
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg := config.LoadProducerConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.TPS <= 0 {
		slog.Error("tps must be greater than zero", "tps", cfg.TPS)
		os.Exit(1)
	}
	if cfg.Workers <= 0 {
		slog.Error("workers must be greater than zero", "workers", cfg.Workers)
		os.Exit(1)
	}

	brokers := kafkautil.SplitCSV(cfg.KafkaBrokers)
	if err := kafkautil.EnsureTopic(ctx, brokers, cfg.KafkaTopic, cfg.KafkaPartitions, 1); err != nil {
		slog.Error("failed to ensure kafka topic", "error", err)
		os.Exit(1)
	}

	producerBatch := producerBatchSize(cfg.TPS)
	writerBatch := maxInt(1, producerBatch/maxInt(1, cfg.KafkaPartitions))

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  cfg.KafkaTopic,
		Balancer:               &kafka.RoundRobin{ChunkSize: writerBatch},
		RequiredAcks:           kafka.RequireOne,
		BatchSize:              writerBatch,
		BatchTimeout:           5 * time.Millisecond,
		WriteTimeout:           5 * time.Second,
		AllowAutoTopicCreation: true,
	}
	defer writer.Close()

	unlimited := cfg.Duration <= 0
	targetRequests := totalRequests(cfg.TPS, cfg.Duration)

	var nextSeq, attempted, sent, failed, late, maxLagNanos atomic.Int64

	slog.Info("producer starting",
		"kafka_brokers", cfg.KafkaBrokers,
		"kafka_topic", cfg.KafkaTopic,
		"kafka_partitions", cfg.KafkaPartitions,
		"tps", cfg.TPS,
		"workers", cfg.Workers,
		"duration", cfg.Duration,
		"producer_batch", producerBatch,
	)

	var wg sync.WaitGroup
	progressDone := make(chan struct{})
	start := time.Now()

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-progressDone:
				return
			case <-ticker.C:
				elapsed := time.Since(start).Seconds()
				s := sent.Load()
				f := failed.Load()
				var tps float64
				if elapsed > 0 {
					tps = float64(s) / elapsed
				}
				slog.Info("progress",
					"sent", s,
					"failed", f,
					"elapsed", fmt.Sprintf("%.1fs", elapsed),
					"actual_tps", fmt.Sprintf("%.0f", tps),
				)
			}
		}
	}()

	for id := 0; id < cfg.Workers; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			producerWorker(
				ctx,
				start,
				writer,
				cfg.TPS,
				id,
				unlimited,
				targetRequests,
				int64(producerBatch),
				&nextSeq,
				&attempted,
				&sent,
				&failed,
				&late,
				&maxLagNanos,
			)
		}(id)
	}

	wg.Wait()
	if !unlimited {
		waitUntil(ctx, start.Add(cfg.Duration))
	}
	close(progressDone)

	elapsed := time.Since(start).Seconds()
	s := sent.Load()
	f := failed.Load()

	fmt.Println()
	fmt.Println("=== Producer Summary ===")
	fmt.Printf("  Sent:     %d\n", s)
	fmt.Printf("  Failed:   %d\n", f)
	fmt.Printf("  Duration: %.1fs\n", elapsed)
	if elapsed > 0 {
		fmt.Printf("  Actual TPS: %.0f\n", float64(s)/elapsed)
	}
}

func producerWorker(
	ctx context.Context,
	start time.Time,
	writer *kafka.Writer,
	tps int,
	id int,
	unlimited bool,
	targetRequests int64,
	batchSize int64,
	nextSeq *atomic.Int64,
	attempted *atomic.Int64,
	sent *atomic.Int64,
	failed *atomic.Int64,
	late *atomic.Int64,
	maxLagNanos *atomic.Int64,
) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*1_000_003))

	for {
		seq, count, ok := claimBatch(nextSeq, unlimited, targetRequests, batchSize)
		if !ok {
			return
		}

		deadline := start.Add(requestDelay(seq+count-1, tps))
		if !waitUntil(ctx, deadline) {
			return
		}
		recordLag(deadline, count, late, maxLagNanos)

		attempted.Add(count)
		if sendLogBatch(ctx, writer, rng, int(count)) {
			sent.Add(count)
		} else {
			failed.Add(count)
		}
	}
}

func claimBatch(nextSeq *atomic.Int64, unlimited bool, targetRequests int64, batchSize int64) (int64, int64, bool) {
	for {
		seq := nextSeq.Load()
		if !unlimited && seq >= targetRequests {
			return 0, 0, false
		}

		count := batchSize
		if !unlimited && seq+count > targetRequests {
			count = targetRequests - seq
		}
		if count <= 0 {
			return 0, 0, false
		}

		if nextSeq.CompareAndSwap(seq, seq+count) {
			return seq, count, true
		}
	}
}

func sendLogBatch(ctx context.Context, writer *kafka.Writer, rng *rand.Rand, count int) bool {
	messages := make([]kafka.Message, count)
	for i := range messages {
		log := randomLog(rng)
		body, err := json.Marshal(log)
		if err != nil {
			return false
		}
		messages[i] = kafka.Message{
			Key:   []byte(log.IP),
			Value: body,
			Time:  log.Timestamp,
		}
	}

	err := writer.WriteMessages(ctx, messages...)
	return err == nil
}

func waitUntil(ctx context.Context, deadline time.Time) bool {
	delay := time.Until(deadline)
	if delay <= 0 {
		return ctx.Err() == nil
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func recordLag(deadline time.Time, count int64, late *atomic.Int64, maxLagNanos *atomic.Int64) {
	lag := time.Since(deadline)
	if lag <= 0 {
		return
	}

	updateMaxLag(maxLagNanos, lag)
	if lag >= lateThreshold {
		late.Add(count)
	}
}

func updateMaxLag(maxLagNanos *atomic.Int64, lag time.Duration) {
	nanos := int64(lag)
	for {
		current := maxLagNanos.Load()
		if nanos <= current {
			return
		}
		if maxLagNanos.CompareAndSwap(current, nanos) {
			return
		}
	}
}

func requestStep(tps int) time.Duration {
	step := time.Duration(int64(time.Second) / int64(tps))
	if step <= 0 {
		return time.Nanosecond
	}
	return step
}

func requestDelay(seq int64, tps int) time.Duration {
	return time.Duration(seq * int64(time.Second) / int64(tps))
}

func totalRequests(tps int, duration time.Duration) int64 {
	if duration <= 0 {
		return 0
	}
	return int64(duration) * int64(tps) / int64(time.Second)
}

func producerBatchSize(tps int) int {
	size := int(int64(tps) * int64(producerBatchWindow) / int64(time.Second))
	if size < 1 {
		return 1
	}
	if size > maxProducerBatch {
		return maxProducerBatch
	}
	return size
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func randomLog(rng *rand.Rand) model.AccessLog {
	return model.AccessLog{
		Timestamp: time.Now().UTC(),
		IP:        fmt.Sprintf("10.%d.%d.%d", rng.Intn(255), rng.Intn(255), rng.Intn(255)),
		Method:    methods[rng.Intn(len(methods))],
		Path:      paths[rng.Intn(len(paths))],
		Status:    statuses[rng.Intn(len(statuses))],
	}
}
