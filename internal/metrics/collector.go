package metrics

import "sync"

type Collector struct {
	mu           sync.RWMutex
	Processed    int64
	Senders      map[string]int64
	ProcessedIDs map[string]struct{}
}

func NewCollector() *Collector {
	return &Collector{
		Senders:      make(map[string]int64),
		ProcessedIDs: make(map[string]struct{}),
	}
}
func (c *Collector) RecordMessageUsingKafka(
	messageID string,
	sender string,
) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Has this email already been processed?
	if _, exists := c.ProcessedIDs[messageID]; exists {
		return false
	}

	// Mark as processed.
	c.ProcessedIDs[messageID] = struct{}{}

	// Update aggregation.
	c.Processed++
	c.Senders[sender]++

	return true
}
func (c *Collector) RecordMessage(
	sender string,
) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Update aggregation.
	c.Processed++
	c.Senders[sender]++

}
func (c *Collector) GetProcessed() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Processed
}
func (c *Collector) GetMetrics() Metrics {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// Create a copy of the sender counts to avoid exposing internal state.
	senderCountsCopy := make(map[string]int64, len(c.Senders))
	for sender, count := range c.Senders {
		senderCountsCopy[sender] = count
	}

	return Metrics{
		ProcessedMessages: c.Processed,
		SenderCounts:      senderCountsCopy,
	}
}

func (c *Collector) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Processed = 0
	c.Senders = make(map[string]int64)
}
