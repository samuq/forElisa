package api

import (
	"encoding/json"
	"errors"
	"example/forelisa/internal/helpers"
	"example/forelisa/internal/ingestion"
	"log"
	"net/http"
)

func (a *API) startHandler(w http.ResponseWriter, r *http.Request) {
	if err := a.manager.Start(false); err != nil {
		if errors.Is(err, ingestion.ErrAlreadyRunning) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if errors.Is(err, ingestion.ErrShuttingDown) {
			http.Error(w, "Service shutting down", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("Ingestion started"))
}

func (a *API) startHandlerLocalFile(w http.ResponseWriter, r *http.Request) {
	if err := a.manager.Start(true); err != nil {
		if errors.Is(err, ingestion.ErrAlreadyRunning) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		if errors.Is(err, ingestion.ErrShuttingDown) {
			http.Error(w, "Service shutting down", http.StatusServiceUnavailable)
			return
		}

		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("Ingestion started"))
}

func (a *API) statusHandler(w http.ResponseWriter, r *http.Request) {
	status := a.manager.Snapshot()

	response := struct {
		Status            ingestion.IngestionState `json:"status"`
		ProcessedMessages int64                    `json:"processed_messages"`
		FailedMessages    int64                    `json:"failed_messages"`
		Error             string                   `json:"error,omitempty"`
		Finished          bool                     `json:"finished"`
	}{
		Status:            status.Status,
		ProcessedMessages: status.ProcessedMessages,
		FailedMessages:    status.FailedMessages,
		Error:             status.Error,
		Finished:          status.Finished,
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("failed to encode status: %v", err)
	}
}

func (a *API) topSendersHandler(w http.ResponseWriter, r *http.Request) {
	metrics := a.manager.GetMetrics()
	sortedSenders := helpers.SortMap(metrics.SenderCounts)

	limit := 10
	if len(sortedSenders) < limit {
		limit = len(sortedSenders)
	}

	response := sortedSenders[:limit]

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("failed to encode top senders: %v", err)
	}
}
