package consumer

import (
	"bytes"
	"context"
	"example/forelisa/internal/email"
	"example/forelisa/internal/metrics"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader    *kafka.Reader
	collector *metrics.Collector
}

func (c *Consumer) GetCollector() *metrics.Collector {
	return c.collector
}
func NewConsumer(
	reader *kafka.Reader,
	collector *metrics.Collector,
) *Consumer {
	return &Consumer{
		reader:    reader,
		collector: collector,
	}
}

func (c *Consumer) Start(ctx context.Context) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)

		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			log.Printf("Kafka fetch failed, retrying: %v", err)

			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
				continue
			}
		}

		// Process message...
		emailParser := email.NewParser()
		messageID := string(msg.Key)
		sender, err := emailParser.ParseSender(
			bytes.NewReader(msg.Value),
		)

		if err != nil {
			log.Printf("Skipping malformed email: %v", err)

			// Commit even skipped messages to avoid repeatedly
			// processing malformed input.
		} else {
			c.collector.RecordMessageUsingKafka(messageID, sender)
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit message: %w", err)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
