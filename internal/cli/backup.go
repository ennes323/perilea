package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/transport"
)

type BackupResult struct {
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

func (c *hubCLI) backup() *cobra.Command {
	var out string
	cmd := &cobra.Command{
		Use:   "backup",
		Short: "Write a hot backup archive of the Hub ledger and code store",
		Args:  cobra.NoArgs,
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, _ []string) (any, error) {
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			target := out
			if target == "" {
				target = fmt.Sprintf("perilea-backup-%s.tar.gz", time.Now().UTC().Format("20060102-150405"))
			}
			abs, err := filepath.Abs(target)
			if err != nil {
				return nil, err
			}
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				return nil, err
			}
			size, sum, err := writeBackupArchive(ctx, client, abs)
			if err != nil {
				return nil, err
			}
			return BackupResult{Path: abs, SizeBytes: size, SHA256: sum}, nil
		}),
	}
	cmd.Flags().StringVar(&out, "out", "", "Destination archive path (defaults to ./perilea-backup-<timestamp>.tar.gz)")
	return cmd
}

type backupWriter interface {
	BackupHub(ctx context.Context, dst io.Writer) error
}

func writeBackupArchive(ctx context.Context, client backupWriter, target string) (int64, string, error) {
	file, err := os.CreateTemp(filepath.Dir(target), ".perilea-backup-*")
	if err != nil {
		return 0, "", err
	}
	tmpPath := file.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return 0, "", err
	}
	hasher := sha256.New()
	counter := &countingWriter{w: io.MultiWriter(file, hasher)}
	err = client.BackupHub(ctx, counter)
	if closeErr := errors.Join(err, file.Close(), ctx.Err()); closeErr != nil {
		return 0, "", closeErr
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return 0, "", err
	}
	cleanup = false
	return counter.n, hex.EncodeToString(hasher.Sum(nil)), nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
