package metrics

type Metrics struct {
	ProcessedMessages int64
	FailedMessages    int64
	SenderCounts      map[string]int64
	Finished          bool
}
