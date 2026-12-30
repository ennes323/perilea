package transport

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"github.com/ennes323/perilea/internal/domain"
)

// CheckoutReader streams a run snapshot to the supplied writer.
type CheckoutReader interface {
	CheckoutRun(ctx context.Context, runID string, dst io.Writer) error
}

// ExtractCheckout stages and checks a complete snapshot before it publishes entries exclusively in dir.
func ExtractCheckout(ctx context.Context, client CheckoutReader, runID, dir string) (int, error) {
	// Stage the complete archive so that a late unsafe entry or a cut stream
	// fails before any snapshot entry reaches dir.
	stage, err := os.MkdirTemp(dir, ".perilea-checkout-*")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(stage)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		buffered := bufio.NewWriterSize(writer, 256*1024)
		err := client.CheckoutRun(ctx, runID, buffered)
		if err == nil {
			err = buffered.Flush()
		}
		writer.CloseWithError(err)
		done <- err
	}()
	err = ExtractCheckoutTar(reader, stage)
	if err == nil {
		// The archive can end before the HTTP response reports a failed transfer.
		_, err = io.Copy(io.Discard, reader)
	} else {
		cancel()
	}
	reader.Close()
	if streamErr := <-done; err == nil {
		err = streamErr
	}
	if err != nil {
		return 0, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	return publishCheckout(ctx, root, stage)
}

// publishCheckout checks the complete staged snapshot against dir before it
// publishes an entry. It creates entries exclusively, creates links last, and
// removes the entries that it created when publication fails.
func publishCheckout(ctx context.Context, root *os.Root, stage string) (count int, err error) {
	tree := domain.NewLinkTree()
	var dirs, files []string
	err = fs.WalkDir(os.DirFS(stage), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		local := filepath.FromSlash(name)
		existing, err := root.Lstat(local)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("extract checkout entry %q: %w", name, err)
		}
		exists := err == nil
		switch {
		case entry.IsDir():
			if exists && !existing.IsDir() {
				return fmt.Errorf("extract checkout entry %q: %w", name, checkoutConflict(local, existing))
			}
			if !exists {
				dirs = append(dirs, local)
			}
			return tree.AddDir(local)
		case exists:
			return fmt.Errorf("extract checkout entry %q: %w", name, checkoutConflict(local, existing))
		case entry.Type().IsRegular():
			files = append(files, local)
			return tree.AddFile(local)
		case entry.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(filepath.Join(stage, local))
			if err != nil {
				return err
			}
			return tree.AddLink(local, target)
		default:
			return fmt.Errorf("%w: %q", ErrUnsupportedCheckoutEntry, name)
		}
	})
	if err != nil {
		return 0, err
	}
	// Links that already exist in dir take part in the resolution of staged links.
	if err := tree.Check(domain.FSLinkReader(root.FS())); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrUnsupportedCheckoutEntry, err)
	}

	var created []string
	defer func() {
		if err != nil {
			for _, name := range slices.Backward(created) {
				err = errors.Join(err, root.Remove(name))
			}
			count = 0
		}
	}()
	for _, local := range dirs {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if err := root.Mkdir(local, 0o755); err != nil {
			return 0, fmt.Errorf("extract checkout entry %q: %w", local, err)
		}
		created = append(created, local)
	}
	stageName := filepath.Base(stage)
	for _, local := range files {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		stagedRel := filepath.Join(stageName, local)
		err := root.Link(stagedRel, local)
		if err != nil && !errors.Is(err, os.ErrExist) {
			err = copyCheckoutExclusive(root, stagedRel, local)
		}
		if err != nil {
			return 0, fmt.Errorf("extract checkout entry %q: %w", local, err)
		}
		created = append(created, local)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	links, err := createCheckoutLinks(root, tree)
	created = append(created, links...)
	if err != nil {
		return 0, err
	}
	return len(files) + len(links), ctx.Err()
}

// createCheckoutLinks creates the links of a checked tree exclusively and then
// checks the links that the file system resolves. It removes its links when it fails.
func createCheckoutLinks(root *os.Root, tree *domain.LinkTree) (created []string, err error) {
	defer func() {
		if err != nil {
			for _, name := range created {
				err = errors.Join(err, root.Remove(name))
			}
			created = nil
		}
	}()
	for _, name := range tree.Links() {
		if err := root.Symlink(tree.Target(name), name); err != nil {
			return created, fmt.Errorf("extract checkout entry %q: %w", name, err)
		}
		created = append(created, name)
	}
	if err := tree.CheckRealized(root.FS()); err != nil {
		return created, fmt.Errorf("%w: %w", ErrUnsupportedCheckoutEntry, err)
	}
	return created, nil
}

// checkoutConflict reports an existing entry where a checkout must create one.
func checkoutConflict(name string, existing fs.FileInfo) error {
	if existing.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("existing symlink %q could escape the checkout directory: %w", name, fs.ErrExist)
	}
	return fmt.Errorf("existing entry %q: %w", name, fs.ErrExist)
}

func copyCheckoutExclusive(root *os.Root, srcRel, dstRel string) error {
	src, err := root.Open(srcRel)
	if err != nil {
		return err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return err
	}
	mode := info.Mode().Perm()
	dst, err := root.OpenFile(dstRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(dst, src)
	if copyErr == nil {
		copyErr = dst.Chmod(mode)
	}
	closeErr := dst.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		_ = root.Remove(dstRel)
		return err
	}
	return nil
}
