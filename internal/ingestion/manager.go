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

var (
	ErrAlreadyRunning = errors.New("ingestion already running")
	ErrShuttingDown   = errors.New("ingestion manager is shutting down")
)

const (
	StateIdle      IngestionState = "idle"
	StateRunning   IngestionState = "running"
	StateCompleted IngestionState = "completed"
	StateFailed    IngestionState = "failed"
	StateCancelled IngestionState = "cancelled"
)

type Status struct {
	Status            IngestionState `json:"status"`
	ProcessedMessages int64          `json:"processed_messages"`
	Error             string         `json:"error,omitempty"`
}

type Snapshot struct {
	Status            IngestionState
	ProcessedMessages int64
	FailedMessages    int64
	Error             string
	Finished          bool
}

type Manager struct {
	mu        sync.RWMutex
	collector *metrics.Collector
	status    Status
	cfg       *config.Config

	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	shuttingDown bool
}

func NewManager(cfg *config.Config) *Manager {
	ctx, cancel := context.WithCancel(context.Background())

	return &Manager{
		status: Status{
			Status:            StateIdle,
			ProcessedMessages: 0,
			Error:             "",
		},
		collector: metrics.NewCollector(),
		cfg:       cfg,
		ctx:       ctx,
		cancel:    cancel,
	}
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := m.collector.GetMetrics()

	return Snapshot{
		Status:            m.status.Status,
		ProcessedMessages: metrics.ProcessedMessages,
		FailedMessages:    metrics.FailedMessages,
		Error:             m.status.Error,
		Finished: m.status.Status == StateCompleted ||
			m.status.Status == StateFailed ||
			m.status.Status == StateCancelled,
	}
}

func (m *Manager) GetMetrics() metrics.Metrics {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := m.collector.GetMetrics()
	metrics.Finished = m.status.Status == StateCompleted || m.status.Status == StateFailed || m.status.Status == StateCancelled

	return metrics
}
func (m *Manager) Start(isLocal bool) error {
	m.mu.Lock()

	if m.shuttingDown {
		m.mu.Unlock()
		return ErrShuttingDown
	}

	if m.status.Status == StateRunning {
		m.mu.Unlock()
		return ErrAlreadyRunning
	}

	m.collector.Reset()
	m.status.Status = StateRunning
	m.status.ProcessedMessages = 0
	m.status.Error = ""

	m.wg.Add(1)

	m.mu.Unlock()

	go func() {
		defer m.wg.Done()

		start := time.Now()

		urlOrPath := m.cfg.DatasetURL
		if isLocal {
			urlOrPath = m.cfg.DatasetPath
		}

		err := ingestArchive(
			m.ctx,
			m.cfg.WorkerCount,
			urlOrPath,
			m.collector,
			isLocal,
		)

		elapsed := time.Since(start)
		processed := m.collector.GetProcessed()
		switch {
		case errors.Is(err, context.Canceled):
			log.Printf("Ingestion cancelled after %d messages", processed)

		case err != nil:
			log.Printf("Ingestion failed after %d messages: %v", processed, err)

		default:
			log.Printf(
				"Ingestion completed: %d messages in %s (%.0f messages/sec)",
				processed,
				elapsed,
				float64(processed)/elapsed.Seconds(),
			)
		}

		m.mu.Lock()
		defer m.mu.Unlock()

		switch {
		case errors.Is(err, context.Canceled):
			m.status.Status = StateCancelled

		case err != nil:
			m.status.Status = StateFailed
			m.status.Error = err.Error()

		default:
			m.status.Status = StateCompleted
		}
	}()

	return nil
}
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()

	m.shuttingDown = true
	m.cancel()

	m.mu.Unlock()

	done := make(chan struct{})

	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}
