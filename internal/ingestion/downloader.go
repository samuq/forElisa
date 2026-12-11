package ingestion

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/klauspost/pgzip"
)

func ingestReader(rc io.ReadCloser) (*tar.Reader, io.Closer, error) {
	gz, err := pgzip.NewReaderN(rc, 1<<20, 4)
	if err != nil {
		rc.Close()
		return nil, nil, fmt.Errorf("create pgzip reader: %w", err)
	}

	tr := tar.NewReader(gz)
	closer := &archiveCloser{
		gz:   gz,
		body: rc,
	}

	return tr, closer, nil
}

func openArchive(ctx context.Context, url string) (*tar.Reader, io.Closer, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, nil, fmt.Errorf("download failed: %s", resp.Status)
	}

	return ingestReader(resp.Body)
}

func IngestLocal(path string) (*tar.Reader, io.Closer, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("open archive: %w", err)
	}

	return ingestReader(file)
}
