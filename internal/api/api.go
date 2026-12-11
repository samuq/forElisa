package api

import (
	"example/forelisa/internal/ingestion"
	"net/http"
)

type API struct {
	manager *ingestion.Manager
}

func NewAPI(
	manager *ingestion.Manager,

) *API {
	return &API{
		manager: manager,
	}
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /start", a.startHandler)
	mux.HandleFunc("POST /start-local", a.startHandlerLocalFile)
	mux.HandleFunc("GET /status", a.statusHandler)
	mux.HandleFunc("GET /top-senders", a.topSendersHandler)

	return mux
}
