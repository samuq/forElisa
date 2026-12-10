package api

import (
	"example/forelisa/internal/ingestion"
)

type Response struct {
	ProcessedMessages int64                    `json:"processed_messages"`
	SenderCounts      map[string]int64         `json:"sender_counts"`
	Finished          bool                     `json:"finished"`
	Status            ingestion.IngestionState `json:"status"`
}
