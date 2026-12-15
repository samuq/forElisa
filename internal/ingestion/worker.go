package ingestion

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"

	"github.com/klauspost/pgzip"

	"golang.org/x/sync/errgroup"

	"example/forelisa/internal/email"
	"example/forelisa/internal/metrics"
)

type archiveCloser struct {
	gz   *pgzip.Reader
	body io.ReadCloser
}

type emailJob struct {
	content []byte
}

func (c *archiveCloser) Close() error {
	gzErr := c.gz.Close()
	bodyErr := c.body.Close()
	return errors.Join(gzErr, bodyErr)
}

func ingestArchive(
	ctx context.Context,
	workerCount int,
	urlOrPath string,
	collector *metrics.Collector,
	isLocal bool,
) (returnErr error) {
	var tr *tar.Reader
	var closer io.Closer
	var err error

	if isLocal {
		tr, closer, err = IngestLocal(urlOrPath)
	} else {
		tr, closer, err = openArchive(ctx, urlOrPath)
	}

	if err != nil {
		return err
	}
	defer func() {
		if err := closer.Close(); err != nil {
			returnErr = errors.Join(
				returnErr,
				fmt.Errorf("failed to close archive: %w", err),
			)
		}
	}()
	g, ctx := errgroup.WithContext(ctx)

	jobs := make(chan emailJob, workerCount*2)

	// Start workers.
	for i := 0; i < workerCount; i++ {
		g.Go(func() error {
			log.Printf("Worker %d started", i)
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()

				case job, ok := <-jobs:
					if !ok {
						return nil
					}
					emailParser := email.NewParser()
					sender, err := emailParser.ParseSender(
						bytes.NewReader(job.content),
					)
					if err != nil {
						//log.Printf("Skipping malformed email: %v", err)
						continue
					}

					collector.RecordMessage(sender)
				}
			}
		})
	}

	// Read the TAR archive sequentially.
	g.Go(func() error {
		defer close(jobs)

		for {
			if err := ctx.Err(); err != nil {
				return err
			}

			header, err := tr.Next()

			if err == io.EOF {
				return nil
			}

			if err != nil {
				return fmt.Errorf("read tar entry: %w", err)
			}

			// Ignore directories and other non-regular files.
			if !header.FileInfo().Mode().IsRegular() {
				continue
			}

			content, err := io.ReadAll(io.LimitReader(tr, 4096))
			if err != nil {
				return fmt.Errorf("read email file: %w", err)
			}

			select {
			case jobs <- emailJob{content: content}:

			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})

	return g.Wait()
}
