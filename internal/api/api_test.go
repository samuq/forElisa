package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example/forelisa/internal/config"
	"example/forelisa/internal/helpers"
	"example/forelisa/internal/ingestion"
)

func createMiniArchive(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)

	emails := []string{
		"From: top@enron.com\r\n\r\nbody",
		"From: top@enron.com\r\n\r\nbody",
		"From: second@enron.com\r\n\r\nbody",
	}

	for i, body := range emails {
		hdr := &tar.Header{
			Name:     "msg_" + string(rune('a'+i)),
			Mode:     0644,
			Size:     int64(len(body)),
			Typeflag: tar.TypeReg,
		}
		_ = tw.WriteHeader(hdr)
		_, _ = tw.Write([]byte(body))
	}
	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

func TestAPIEndpoints(t *testing.T) {
	payload := createMiniArchive(t)
	datasetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer datasetSrv.Close()

	t.Setenv("DATASET_URL", datasetSrv.URL)
	config, err := config.Load()
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}
	mgr := ingestion.NewManager(config)
	handler := NewAPI(mgr).Handler()

	// 1. POST /start -> 202 Accepted
	req := httptest.NewRequest(http.MethodPost, "/start", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /start expected 202, got %d", rec.Code)
	}

	// 2. Poll GET /status until completed
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		statusReq := httptest.NewRequest(http.MethodGet, "/status", nil)
		statusRec := httptest.NewRecorder()
		handler.ServeHTTP(statusRec, statusReq)

		var statusBody struct {
			Status            string `json:"status"`
			ProcessedMessages int64  `json:"processed_messages"`
		}
		if err := json.NewDecoder(statusRec.Body).Decode(&statusBody); err != nil {
			t.Fatalf("decode /status: %v", err)
		}

		if statusBody.Status == "completed" {
			if statusBody.ProcessedMessages != 3 {
				t.Fatalf("expected 3 messages, got %d", statusBody.ProcessedMessages)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 3. GET /top-senders -> verify descending order
	topReq := httptest.NewRequest(http.MethodGet, "/top-senders", nil)
	topRec := httptest.NewRecorder()
	handler.ServeHTTP(topRec, topReq)

	if topRec.Code != http.StatusOK {
		t.Fatalf("GET /top-senders expected 200, got %d", topRec.Code)
	}

	var top []helpers.Entry
	if err := json.NewDecoder(topRec.Body).Decode(&top); err != nil {
		t.Fatalf("decode /top-senders: %v", err)
	}

	if len(top) != 2 || top[0].Key != "top@enron.com" || top[0].Value != 2 {
		t.Fatalf("unexpected top senders result: %+v", top)
	}
}
