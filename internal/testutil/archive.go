package testutil

import (
	"archive/tar"
	"encoding/hex"
	"fmt"
	"math/rand"
)

// WriteArchiveEntries writes deterministic synthetic email entries to a TAR writer.
func WriteArchiveEntries(
	tw *tar.Writer,
	rng *rand.Rand,
	start, end int,
) error {
	body := make([]byte, 2048)

	for i := start; i < end; i++ {
		if _, err := rng.Read(body); err != nil {
			return err
		}

		content := fmt.Sprintf(
			"From: sender-%04d@enron.com\r\nSubject: Test\r\n\r\n%s",
			i,
			hex.EncodeToString(body),
		)

		if err := tw.WriteHeader(&tar.Header{
			Name:     fmt.Sprintf("maildir/sent/%d.", i),
			Mode:     0644,
			Size:     int64(len(content)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			return err
		}

		if _, err := tw.Write([]byte(content)); err != nil {
			return err
		}
	}

	return nil
}
