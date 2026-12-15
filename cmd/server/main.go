package main

import (
	"context"
	"errors"
	api "example/forelisa/internal/api"
	config "example/forelisa/internal/config"
	ingestion "example/forelisa/internal/ingestion"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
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

	// Listen for Ctrl+C and SIGTERM.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	serverErr := make(chan error, 1)

	go func() {
		log.Printf("Server listening on %s", cfg.Address)
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}

	case <-ctx.Done():
		log.Println("Shutdown signal received")
	}

	// Cancel ingestion and wait for workers.
	ingestionCtx, cancelIngestion := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	if err := manager.Shutdown(ingestionCtx); err != nil {
		log.Printf("Ingestion shutdown error: %v", err)
	}
	cancelIngestion()

	// Stop accepting requests and finish active handlers.
	serverCtx, cancelServer := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	if err := server.Shutdown(serverCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
		_ = server.Close()
	}
	cancelServer()

	log.Println("Application stopped")
}
