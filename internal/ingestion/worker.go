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

	// Each worker owns its accumulator.
	accumulators := make([]*metrics.Accumulator, workerCount)

	for i := 0; i < workerCount; i++ {
		accumulator := metrics.NewAccumulator()
		accumulators[i] = accumulator

		workerID := i
		g.Go(func() error {
			log.Printf("Worker %d started", workerID)

			// Reuse one parser for this worker.
			parser := email.NewParser()
			defer func() {
				collector.Merge(accumulator)
			}()
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()

				case job, ok := <-jobs:
					if !ok {
						return nil
					}

					sender, err := parser.ParseSender(
						bytes.NewReader(job.content),
					)
					if err != nil {
						continue
					}

					const batchSize = 500

					// After recording a message:
					accumulator.RecordMessage(sender)

					if accumulator.Processed >= batchSize {
						collector.Merge(accumulator)
						accumulator.Reset()
					}
				}
			}
		})
	}

	// The TAR reader is sequential, so only this producer
	// reads archive entries.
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

	// Wait until all workers have stopped writing before merging.
	// Merge partial results even if ingestion was cancelled.
	waitErr := g.Wait()

	return waitErr
}
