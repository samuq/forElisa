package main

import (
	"context"
	api "example/forelisa/internal/api"
	config "example/forelisa/internal/config"
	"example/forelisa/internal/consumer"
	ingestion "example/forelisa/internal/ingestion"
	"example/forelisa/internal/metrics"
	"log"
	"net/http"

	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.KafkaBroker),
		Topic:    "emails",
		Balancer: &kafka.Hash{},
	}
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{cfg.KafkaBroker},
		Topic:   "emails",
		GroupID: "forelisa-consumers",
	})
	defer reader.Close()
	consumer := consumer.NewConsumer(
		reader,
		metrics.NewCollector(),
	)
	manager := ingestion.NewManager(writer, consumer)
	if cfg.UseKafka {
		manager.StartConsumer(ctx)
	}
	api := api.NewAPI(manager)

	log.Fatal(http.ListenAndServe(
		cfg.Address,
		api.Handler(),
	))
}
