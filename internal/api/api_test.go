package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example/forelisa/internal/config"
	"example/forelisa/internal/helpers"
	"example/forelisa/internal/ingestion"
	"example/forelisa/internal/testutil"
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

	// 2. Poll GET /status until completed.
	deadline := time.Now().Add(2 * time.Second)
	completed := false

	for time.Now().Before(deadline) {
		statusReq := httptest.NewRequest(http.MethodGet, "/status", nil)
		statusRec := httptest.NewRecorder()
		handler.ServeHTTP(statusRec, statusReq)

		if statusRec.Code != http.StatusOK {
			t.Fatalf("GET /status expected 200, got %d", statusRec.Code)
		}

		var statusBody struct {
			Status            string `json:"status"`
			ProcessedMessages int64  `json:"processed_messages"`
			Finished          bool   `json:"finished"`
		}

		if err := json.NewDecoder(statusRec.Body).Decode(&statusBody); err != nil {
			t.Fatalf("decode /status: %v", err)
		}

		if statusBody.Status == "failed" {
			t.Fatalf("ingestion failed")
		}

		if statusBody.Status == "running" {
			if statusBody.Finished {
				t.Fatal("expected finished=false while running")
			}
		}
		if statusBody.Status == "completed" {
			if statusBody.ProcessedMessages != 3 {
				t.Fatalf("expected 3 messages, got %d",
					statusBody.ProcessedMessages)
			}

			if !statusBody.Finished {
				t.Fatal("expected finished=true")
			}

			completed = true
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	if !completed {
		t.Fatal("ingestion did not complete within 2 seconds")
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

func TestStartReturnsConflictWhenAlreadyRunning(t *testing.T) {
	payload := createMiniArchive(t)
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		<-release
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	defer close(release)

	t.Setenv("DATASET_URL", srv.URL)

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}

	mgr := ingestion.NewManager(cfg)
	handler := NewAPI(mgr).Handler()

	first := httptest.NewRecorder()
	handler.ServeHTTP(
		first,
		httptest.NewRequest(http.MethodPost, "/start", nil),
	)

	if first.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", first.Code)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(
		second,
		httptest.NewRequest(http.MethodPost, "/start", nil),
	)

	if second.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", second.Code)
	}
}

func TestStatusReportsLiveProgress(t *testing.T) {
	const messageCount = 3000
	const entriesBeforePause = 1500
	const batchSize = 500

	prefixSent := make(chan struct{})
	release := make(chan struct{})

	datasetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gz := gzip.NewWriter(w)
		tw := tar.NewWriter(gz)

		rng := rand.New(rand.NewSource(1))

		if err := testutil.WriteArchiveEntries(tw, rng, 0, entriesBeforePause); err != nil {
			t.Errorf("write initial archive entries: %v", err)
			return
		}
		malformed := "Not a valid RFC 5322 email header"

		if err := tw.WriteHeader(&tar.Header{
			Name:     "malformed-email",
			Mode:     0644,
			Size:     int64(len(malformed)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			t.Errorf("write malformed email header: %v", err)
			return
		}

		if _, err := tw.Write([]byte(malformed)); err != nil {
			t.Errorf("write malformed email: %v", err)
			return
		}

		if err := gz.Flush(); err != nil {
			t.Errorf("flush gzip stream: %v", err)
			return
		}

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		close(prefixSent)
		<-release

		if err := testutil.WriteArchiveEntries(
			tw, rng, entriesBeforePause, messageCount,
		); err != nil {
			t.Errorf("write remaining archive entries: %v", err)
			return
		}

		if err := tw.Close(); err != nil {
			t.Errorf("close tar writer: %v", err)
			return
		}
		if err := gz.Close(); err != nil {
			t.Errorf("close gzip writer: %v", err)
		}
	}))
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		datasetSrv.Close()
	}()

	t.Setenv("DATASET_URL", datasetSrv.URL)
	t.Setenv("WORKER_COUNT", "1")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	mgr := ingestion.NewManager(cfg)
	handler := NewAPI(mgr).Handler()

	startRec := httptest.NewRecorder()
	handler.ServeHTTP(startRec, httptest.NewRequest(http.MethodPost, "/start", nil))

	if startRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", startRec.Code)
	}

	select {
	case <-prefixSent:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not send initial archive entries")
	}

	deadline := time.Now().Add(15 * time.Second)
	var statusBody struct {
		Status            string `json:"status"`
		ProcessedMessages int64  `json:"processed_messages"`
		Finished          bool   `json:"finished"`
		FailedMessages    int64  `json:"failed_messages"`
	}

	for time.Now().Before(deadline) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(
			rec,
			httptest.NewRequest(http.MethodGet, "/status", nil),
		)

		if rec.Code != http.StatusOK {
			t.Fatalf("GET /status expected 200, got %d", rec.Code)
		}

		if err := json.NewDecoder(rec.Body).Decode(&statusBody); err != nil {
			t.Fatalf("decode status response: %v", err)
		}

		if statusBody.ProcessedMessages >= batchSize {
			break
		}

		if statusBody.Status != string(ingestion.StateRunning) {
			t.Fatalf("expected running, got %q", statusBody.Status)
		}

		time.Sleep(10 * time.Millisecond)
	}

	if statusBody.ProcessedMessages < batchSize {
		t.Fatalf("expected at least %d processed messages, got %d",
			batchSize, statusBody.ProcessedMessages)
	}

	if statusBody.Status != string(ingestion.StateRunning) {
		t.Fatalf("expected running, got %q", statusBody.Status)
	}
	if statusBody.Finished {
		t.Fatal("expected finished=false while ingestion is running")
	}

	close(release)

	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(
			rec,
			httptest.NewRequest(http.MethodGet, "/status", nil),
		)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /status expected 200, got %d", rec.Code)
		}
		if err := json.NewDecoder(rec.Body).Decode(&statusBody); err != nil {
			t.Fatalf("decode final status: %v", err)
		}

		if statusBody.Status == string(ingestion.StateCompleted) {
			break
		}

		if statusBody.Status == string(ingestion.StateFailed) {
			t.Fatal("ingestion failed")
		}

		time.Sleep(10 * time.Millisecond)
	}

	if statusBody.Status != string(ingestion.StateCompleted) {
		t.Fatalf("expected completed, got %q", statusBody.Status)
	}
	if !statusBody.Finished {
		t.Fatal("expected finished=true after completion")
	}
	if statusBody.ProcessedMessages != messageCount {
		t.Fatalf("expected %d messages, got %d",
			messageCount, statusBody.ProcessedMessages)
	}
	if statusBody.FailedMessages != 1 {
		t.Fatalf("expected 1 failed message, got %d",
			statusBody.FailedMessages)
	}
}
