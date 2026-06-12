package stats

import (
	"encoding/json"
	"sync/atomic"
	"time"
)

type Collector struct {
	Received       atomic.Int64
	Accepted       atomic.Int64
	Rejected       atomic.Int64
	Processed      atomic.Int64
	InsertFailed   atomic.Int64
	BatchesOK      atomic.Int64
	BatchesFailed  atomic.Int64
	RetryTotal     atomic.Int64
	QueueDepth     atomic.Int64
	TotalBatchSize atomic.Int64
	startTime      time.Time
}

func New() *Collector {
	return &Collector{startTime: time.Now()}
}

func (c *Collector) IncrReceived() {
	c.Received.Add(1)
}

func (c *Collector) IncrAccepted() {
	c.Accepted.Add(1)
}

func (c *Collector) IncrRejected() {
	c.Rejected.Add(1)
}

func (c *Collector) IncrProcessed() {
	c.Processed.Add(1)
}

func (c *Collector) IncrProcessedN(n int64) {
	c.Processed.Add(n)
}

func (c *Collector) IncrInsertFailed(n int64) {
	c.InsertFailed.Add(n)
}

func (c *Collector) IncrBatchesOK() {
	c.BatchesOK.Add(1)
}

func (c *Collector) IncrBatchesFailed() {
	c.BatchesFailed.Add(1)
}

func (c *Collector) IncrRetry() {
	c.RetryTotal.Add(1)
}

func (c *Collector) SetQueueDepth(d int) {
	c.QueueDepth.Store(int64(d))
}

func (c *Collector) RecordBatchSize(n int) {
	c.TotalBatchSize.Add(int64(n))
}

type Snapshot struct {
	UptimeSeconds float64 `json:"uptime_seconds"`
	Received      int64   `json:"received"`
	Accepted      int64   `json:"accepted"`
	Rejected      int64   `json:"rejected"`
	Processed     int64   `json:"processed"`
	InsertFailed  int64   `json:"insert_failed"`
	BatchesOK     int64   `json:"batches_ok"`
	BatchesFailed int64   `json:"batches_failed"`
	RetryTotal    int64   `json:"retry_total"`
	QueueDepth    int64   `json:"queue_depth"`
	AvgBatchSize  float64 `json:"avg_batch_size"`
	ReceiveTPS    float64 `json:"receive_tps"`
	ProcessTPS    float64 `json:"process_tps"`
	RejectRate    float64 `json:"reject_rate_pct"`
}

func (c *Collector) Snapshot() Snapshot {
	uptime := time.Since(c.startTime).Seconds()
	received := c.Received.Load()
	processed := c.Processed.Load()
	batchesOK := c.BatchesOK.Load()

	var avgBatch float64
	if batchesOK > 0 {
		avgBatch = float64(c.TotalBatchSize.Load()) / float64(batchesOK)
	}

	var rejectRate float64
	if received > 0 {
		rejectRate = float64(c.Rejected.Load()) / float64(received) * 100
	}

	var receiveTPS, processTPS float64
	if uptime > 0 {
		receiveTPS = float64(received) / uptime
		processTPS = float64(processed) / uptime
	}

	return Snapshot{
		UptimeSeconds: uptime,
		Received:      received,
		Accepted:      c.Accepted.Load(),
		Rejected:      c.Rejected.Load(),
		Processed:     processed,
		InsertFailed:  c.InsertFailed.Load(),
		BatchesOK:     batchesOK,
		BatchesFailed: c.BatchesFailed.Load(),
		RetryTotal:    c.RetryTotal.Load(),
		QueueDepth:    c.QueueDepth.Load(),
		AvgBatchSize:  avgBatch,
		ReceiveTPS:    receiveTPS,
		ProcessTPS:    processTPS,
		RejectRate:    rejectRate,
	}
}

func (c *Collector) JSON() ([]byte, error) {
	return json.MarshalIndent(c.Snapshot(), "", "  ")
}
