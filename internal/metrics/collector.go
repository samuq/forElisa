package metrics

import "sync"

// Accumulator collects metrics for a single ingestion worker.
// It is intentionally not concurrency-safe: each worker owns its instance.
type Accumulator struct {
	Processed int64
	Failed    int64
	Senders   map[string]int64
}

func NewAccumulator() *Accumulator {
	return &Accumulator{
		Senders: make(map[string]int64),
	}
}

func (a *Accumulator) RecordMessage(sender string) {
	a.Processed++
	a.Senders[sender]++
}

func (a *Accumulator) RecordFailed() {
	a.Failed++
}
func (a *Accumulator) Reset() {
	a.Processed = 0
	a.Failed = 0
	clear(a.Senders)
}

type Collector struct {
	mu        sync.RWMutex
	Processed int64
	Failed    int64
	Senders   map[string]int64
}

func NewCollector() *Collector {
	return &Collector{
		Senders: make(map[string]int64),
	}
}

// Merge adds one worker's accumulated metrics to the shared collector.
// The lock is acquired once per worker, rather than once per email.
func (c *Collector) Merge(a *Accumulator) {
	if a == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.Processed += a.Processed
	c.Failed += a.Failed
	for sender, count := range a.Senders {
		c.Senders[sender] += count
	}
}

func (c *Collector) GetProcessed() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Processed
}

func (c *Collector) GetFailed() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Failed
}
func (c *Collector) GetMetrics() Metrics {
	c.mu.RLock()
	defer c.mu.RUnlock()

	senderCountsCopy := make(map[string]int64, len(c.Senders))
	for sender, count := range c.Senders {
		senderCountsCopy[sender] = count
	}

	return Metrics{
		ProcessedMessages: c.Processed,
		SenderCounts:      senderCountsCopy,
		FailedMessages:    c.Failed,
	}
}

func (c *Collector) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.Processed = 0
	c.Failed = 0
	c.Senders = make(map[string]int64)
}
