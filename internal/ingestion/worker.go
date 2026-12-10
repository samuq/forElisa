package ingestion

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"example/forelisa/internal/email"
	"example/forelisa/internal/metrics"
)

type archiveCloser struct {
	gz   *gzip.Reader
	body io.ReadCloser
}

type emailJob struct {
	content []byte
}

func publishEmail(
	ctx context.Context,
	writer *kafka.Writer,
	filename string,
	content []byte,
) error {
	return writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(filename),
		Value: content,
	})
}
func (c *archiveCloser) Close() error {
	gzErr := c.gz.Close()
	bodyErr := c.body.Close()
	return errors.Join(gzErr, bodyErr)
}

func ingestArchive(
	ctx context.Context,
	url string,
	workerCount int,
	collector *metrics.Collector,
	useKafka bool,
	writer *kafka.Writer,
) error {
	tr, closer, err := openArchive(ctx, url)
	if err != nil {
		return err
	}
	header, err := tr.Next()

	if err == io.EOF {
		log.Println("TAR archive reached EOF")
		return nil
	}

	if err != nil {
		return fmt.Errorf("read tar entry: %w", err)
	}

	log.Printf("Reading archive entry: %s", header.Name)
	defer closer.Close()

	g, ctx := errgroup.WithContext(ctx)

	jobs := make(chan emailJob, workerCount*2)
	if !useKafka {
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
							log.Printf("Skipping malformed email: %v", err)
							continue
						}

						collector.RecordMessage(sender)
					}
				}
			})
		}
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

			content, err := io.ReadAll(tr)
			if err != nil {
				return fmt.Errorf("read email file: %w", err)
			}
			if useKafka {
				if err := publishEmail(
					ctx,
					writer,
					header.Name,
					content,
				); err != nil {
					return err
				}
			} else {
				select {
				case jobs <- emailJob{content: content}:

				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	})

	return g.Wait()
}
