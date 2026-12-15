package ingestion

import (
	"context"
	"errors"
	"example/forelisa/internal/config"
	"example/forelisa/internal/metrics"
	"log"
	"sync"
	"time"
)

type IngestionState string

var ErrAlreadyRunning = errors.New("ingestion already running")

const (
	StateIdle      IngestionState = "idle"
	StateRunning   IngestionState = "running"
	StateCompleted IngestionState = "completed"
	StateFailed    IngestionState = "failed"
)

type Status struct {
	Status            IngestionState `json:"status"`
	ProcessedMessages int64          `json:"processed_messages"`
	Error             string         `json:"error,omitempty"`
}

type Snapshot struct {
	Status            IngestionState
	ProcessedMessages int64
	Error             string
	Finished          bool
}

type Manager struct {
	mu        sync.RWMutex
	collector *metrics.Collector
	status    Status
	cfg       *config.Config
}

func NewManager(cfg *config.Config) *Manager {
	return &Manager{
		status: Status{
			Status:            StateIdle,
			ProcessedMessages: 0,
			Error:             "",
		},
		collector: metrics.NewCollector(),
		cfg:       cfg,
	}
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := m.collector.GetMetrics()

	return Snapshot{
		Status:            m.status.Status,
		ProcessedMessages: metrics.ProcessedMessages,
		Error:             m.status.Error,
		Finished: m.status.Status == StateCompleted ||
			m.status.Status == StateFailed,
	}
}

func (m *Manager) GetMetrics() metrics.Metrics {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := m.collector.GetMetrics()
	metrics.Finished = m.status.Status == StateCompleted || m.status.Status == StateFailed

	return metrics
}
func (m *Manager) Start(isLocal bool) error {
	m.mu.Lock()
	if m.status.Status == StateRunning {
		m.mu.Unlock()
		return ErrAlreadyRunning
	}
	m.collector.Reset()
	m.status.Status = StateRunning
	m.status.ProcessedMessages = 0
	m.status.Error = ""

	m.mu.Unlock()

	go func() {
		start := time.Now()
		urlOrPath := m.cfg.DatasetURL
		if isLocal {
			urlOrPath = m.cfg.DatasetPath
		}

		err := ingestArchive(context.Background(), m.cfg.WorkerCount, urlOrPath, m.collector, isLocal)

		elapsed := time.Since(start)

		log.Printf(
			"Ingestion completed: %d messages in %s (%.0f messages/sec)",
			m.collector.GetProcessed(),
			elapsed,
			float64(m.collector.GetProcessed())/elapsed.Seconds(),
		)

		m.mu.Lock()
		defer m.mu.Unlock()

		m.status.Status = StateCompleted
		if err != nil {
			m.status.Status = StateFailed
			m.status.Error = err.Error()
		}
	}()

	return nil
}
