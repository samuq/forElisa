package main

import (
	api "example/forelisa/internal/api"
	config "example/forelisa/internal/config"
	ingestion "example/forelisa/internal/ingestion"
	"log"
	"net/http"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	manager := ingestion.NewManager(cfg)

	api := api.NewAPI(manager)

	log.Fatal(http.ListenAndServe(
		cfg.Address,
		api.Handler(),
	))
}
