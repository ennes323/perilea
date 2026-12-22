package hub

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/ennes323/perilea/internal/transport"
)

// BackupHub writes a gzipped tar archive containing a consistent hot snapshot
// of hub.db, a self-contained code.bundle (when refs exist), and manifest.json.
func (h *Hub) BackupHub(ctx context.Context, dst io.Writer) error {
	stage, err := os.MkdirTemp("", "perilea-backup-*")
	if err != nil {
		return fmt.Errorf("create backup staging directory: %w", err)
	}
	defer os.RemoveAll(stage)

	dbPath := filepath.Join(stage, "hub.db")
	if err := h.store.Backup(ctx, dbPath); err != nil {
		return err
	}
	dbSHA, dbSize, err := hashFile(dbPath)
	if err != nil {
		return fmt.Errorf("hash ledger backup: %w", err)
	}

	bundlePath := filepath.Join(stage, "code.bundle")
	hasBundle, err := h.git.BackupBundle(ctx, bundlePath)
	if err != nil {
		return err
	}
	var bundleSHA string
	var bundleSize int64
	if hasBundle {
		bundleSHA, bundleSize, err = hashFile(bundlePath)
		if err != nil {
			return fmt.Errorf("hash code bundle: %w", err)
		}
	}

	now := h.cfg.Clock().UTC()
	manifest := transport.HubBackupManifest{
		Version:          h.cfg.Version,
		HubHome:          h.cfg.HubHome,
		SchemaVersion:    h.store.SchemaVersion(),
		CreatedAt:        now,
		HubDBSHA256:      dbSHA,
		HubDBBytes:       dbSize,
		HasCodeBundle:    hasBundle,
		CodeBundleSHA256: bundleSHA,
		CodeBundleBytes:  bundleSize,
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("encode backup manifest: %w", err)
	}
	manifestBytes = append(manifestBytes, '\n')

	gz := gzip.NewWriter(dst)
	tw := tar.NewWriter(gz)
	if err := writeTarBytes(tw, "manifest.json", manifestBytes, now); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return err
	}
	if err := writeTarFile(tw, "hub.db", dbPath, dbSize, now); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return err
	}
	if hasBundle {
		if err := writeTarFile(tw, "code.bundle", bundlePath, bundleSize, now); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return err
		}
	}
	return errors.Join(tw.Close(), gz.Close())
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	hasher := sha256.New()
	n, err := io.Copy(hasher, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hasher.Sum(nil)), n, nil
}

func writeTarBytes(tw *tar.Writer, name string, data []byte, modTime time.Time) error {
	hdr := &tar.Header{
		Name:     name,
		Mode:     0o600,
		Size:     int64(len(data)),
		ModTime:  modTime,
		Typeflag: tar.TypeReg,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := tw.Write(data)
	return err
}

func writeTarFile(tw *tar.Writer, name, path string, size int64, modTime time.Time) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	hdr := &tar.Header{
		Name:     name,
		Mode:     0o600,
		Size:     size,
		ModTime:  modTime,
		Typeflag: tar.TypeReg,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err = io.Copy(tw, f)
	return err
}
