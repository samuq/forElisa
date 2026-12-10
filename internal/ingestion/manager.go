package ingestion

import (
	"context"
	"errors"
	"example/forelisa/internal/config"
	"example/forelisa/internal/consumer"
	"example/forelisa/internal/metrics"
	"log"
	"sync"

	"github.com/segmentio/kafka-go"
)

type IngestionState string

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

type Manager struct {
	mu        sync.RWMutex
	collector *metrics.Collector
	status    Status
	writer    *kafka.Writer
	consumer  *consumer.Consumer
}

func NewManager(
	writer *kafka.Writer,
	consumer *consumer.Consumer,
) *Manager {
	return &Manager{
		status: Status{
			Status:            StateIdle,
			ProcessedMessages: 0,
			Error:             "",
		},
		collector: consumer.GetCollector(),
		writer:    writer,
		consumer:  consumer,
	}
}

func (m *Manager) Status() Status {
	m.mu.RLock()
	status := m.status
	m.mu.RUnlock()

	status.ProcessedMessages = m.collector.GetProcessed()

	return status
}

func (m *Manager) GetMetrics() metrics.Metrics {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := m.collector.GetMetrics()
	metrics.Finished = m.status.Status == StateCompleted || m.status.Status == StateFailed

	return metrics
}
func (m *Manager) Start() error {
	m.mu.Lock()
	m.collector.Reset()
	if m.status.Status == StateRunning {
		m.mu.Unlock()
		return errors.New("ingestion already running")
	}

	m.status.Status = StateRunning
	m.status.ProcessedMessages = 0
	m.status.Error = ""

	m.mu.Unlock()
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		err := ingestArchive(
			context.Background(),
			cfg.DatasetURL,
			cfg.WorkerCount,
			m.collector,
			cfg.UseKafka,
			m.writer,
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
func (m *Manager) StartConsumer(ctx context.Context) {
	go func() {
		if err := m.consumer.Start(ctx); err != nil {
			log.Printf("Kafka consumer stopped: %v", err)
		}
	}()
}
