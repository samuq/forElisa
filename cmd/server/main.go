package main

import (
	"errors"
	api "example/forelisa/internal/api"
	config "example/forelisa/internal/config"
	ingestion "example/forelisa/internal/ingestion"
	"log"
	"net/http"
	"time"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	manager := ingestion.NewManager(cfg)

	api := api.NewAPI(manager)

	server := &http.Server{
		Addr:              cfg.Address,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Printf("Server listening on %s", cfg.Address)

	if err := server.ListenAndServe(); err != nil &&
		!errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("HTTP server failed: %v", err)
	}
}
