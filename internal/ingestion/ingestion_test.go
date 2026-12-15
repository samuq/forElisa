package ingestion

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example/forelisa/internal/config"
	"example/forelisa/internal/metrics"
)

// buildTestArchive creates a valid .tar.gz payload in memory with sample emails,
// directories, and malformed entries.
func buildTestArchive(t *testing.T) []byte {
	t.Helper()

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)

	entries := []struct {
		name    string
		content string
		isDir   bool
	}{
		{name: "maildir/", isDir: true},
		{name: "maildir/sent/1.", content: "From: Alice@enron.com\r\nTo: bob@enron.com\r\nSubject: Hi\r\n\r\nHello Bob"},
		{name: "maildir/sent/2.", content: "From: \"Alice Smith\" <alice@enron.com>\r\nSubject: Re: Hi\r\n\r\nFollow up"},
		{name: "maildir/sent/3.", content: "From: bob@enron.com\r\nSubject: Update\r\n\r\nDone"},
		{name: "maildir/sent/4.", content: "From: charlie@enron.com\r\nSubject: Test\r\n\r\nBody"},
		{name: "maildir/sent/malformed.", content: "Not a valid RFC 5322 email header"},
		{name: "maildir/sent/empty-from.", content: "From: \r\nSubject: Empty\r\n\r\nBody"},
	}

	for _, e := range entries {
		if e.isDir {
			hdr := &tar.Header{
				Name:     e.name,
				Mode:     0755,
				Typeflag: tar.TypeDir,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				t.Fatalf("write dir header: %v", err)
			}
			continue
		}

		hdr := &tar.Header{
			Name:     e.name,
			Mode:     0644,
			Size:     int64(len(e.content)),
			Typeflag: tar.TypeReg,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write file header: %v", err)
		}
		if _, err := tw.Write([]byte(e.content)); err != nil {
			t.Fatalf("write file body: %v", err)
		}
	}

	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}

	return buf.Bytes()
}

func TestIngestArchive_HTTPAndLocal(t *testing.T) {
	archiveBytes := buildTestArchive(t)

	// 1. Test HTTP streaming ingestion
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(archiveBytes)
	}))
	defer srv.Close()

	collector := metrics.NewCollector()
	err := ingestArchive(context.Background(), 4, srv.URL, collector, false)
	if err != nil {
		t.Fatalf("ingestArchive (HTTP) failed: %v", err)
	}

	m := collector.GetMetrics()
	if m.ProcessedMessages != 4 {
		t.Fatalf("expected 4 valid messages, got %d", m.ProcessedMessages)
	}
	if m.SenderCounts["alice@enron.com"] != 2 {
		t.Errorf("expected alice@enron.com count=2, got %d", m.SenderCounts["alice@enron.com"])
	}
	if m.SenderCounts["bob@enron.com"] != 1 {
		t.Errorf("expected bob@enron.com count=1, got %d", m.SenderCounts["bob@enron.com"])
	}

	// 2. Test Local file ingestion
	tmpFile := filepath.Join(t.TempDir(), "enron_test.tar.gz")
	if err := os.WriteFile(tmpFile, archiveBytes, 0644); err != nil {
		t.Fatalf("write temp archive: %v", err)
	}

	localCollector := metrics.NewCollector()
	err = ingestArchive(context.Background(), 4, tmpFile, localCollector, true)
	if err != nil {
		t.Fatalf("ingestArchive (Local) failed: %v", err)
	}

	if localCollector.GetProcessed() != 4 {
		t.Fatalf("expected 4 valid local messages, got %d", localCollector.GetProcessed())
	}
}

func TestManager_LifecycleAndConflict(t *testing.T) {
	archiveBytes := buildTestArchive(t)

	// Slow server so we can assert StateRunning and 409 Conflict behavior
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(archiveBytes)
	}))
	defer srv.Close()

	t.Setenv("DATASET_URL", srv.URL)
	t.Setenv("WORKER_COUNT", "2")
	config, err := config.Load()
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}
	mgr := NewManager(config)

	if err := mgr.Start(false); err != nil {
		t.Fatalf("expected first Start to succeed, got: %v", err)
	}

	// Second Start while running must fail without resetting metrics
	if err := mgr.Start(false); err == nil {
		t.Fatalf("expected error when starting already running ingestion")
	}

	if st := mgr.Snapshot(); st.Status != StateRunning {
		t.Fatalf("expected state %q, got %q", StateRunning, st.Status)
	}

	// Unblock HTTP response and wait for completion
	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if mgr.Snapshot().Status == StateCompleted {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if st := mgr.Snapshot(); st.Status != StateCompleted {
		t.Fatalf("expected state %q, got %q (err: %s)", StateCompleted, st.Status, st.Error)
	}
	if mgr.Snapshot().ProcessedMessages != 4 {
		t.Fatalf("expected 4 processed messages, got %d", mgr.Snapshot().ProcessedMessages)
	}
}

func TestManager_ShutdownCancelsRunningIngestion(t *testing.T) {
	requestStarted := make(chan struct{})
	requestCancelled := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		close(requestStarted)

		// Keep the request open until the client cancels it.
		<-r.Context().Done()
		close(requestCancelled)
	}))
	defer srv.Close()

	t.Setenv("DATASET_URL", srv.URL)
	t.Setenv("WORKER_COUNT", "2")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	mgr := NewManager(cfg)

	if err := mgr.Start(false); err != nil {
		t.Fatalf("start ingestion: %v", err)
	}

	// Ensure the HTTP request is actually running before shutdown.
	select {
	case <-requestStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("ingestion did not start HTTP request")
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	if err := mgr.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	select {
	case <-requestCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP request was not cancelled")
	}

	snapshot := mgr.Snapshot()

	if snapshot.Status != StateCancelled {
		t.Fatalf(
			"expected status %q, got %q (error: %s)",
			StateCancelled,
			snapshot.Status,
			snapshot.Error,
		)
	}
}

func TestManager_StartAfterShutdown(t *testing.T) {
	cfg := &config.Config{}
	mgr := NewManager(cfg)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	if err := mgr.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	err := mgr.Start(false)

	if !errors.Is(err, ErrShuttingDown) {
		t.Fatalf(
			"expected ErrShuttingDown, got %v",
			err,
		)
	}
}
