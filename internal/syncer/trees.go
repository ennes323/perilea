package syncer

import (
	"archive/tar"
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/ennes323/perilea/internal/domain"
)

type TreeCache struct {
	baseDir string
}

func NewTreeCache(baseDir string) *TreeCache {
	return &TreeCache{baseDir: baseDir}
}

func validTreeHash(treeHash string) bool {
	return lowercaseHex(treeHash, 40) || lowercaseHex(treeHash, 64)
}

func (c *TreeCache) HasTree(treeHash string) bool {
	if !validTreeHash(treeHash) {
		return false
	}
	return c.treeReady(filepath.Join(c.baseDir, treeHash))
}

func (c *TreeCache) treeReady(path string) bool {
	tree, err := os.Lstat(path)
	if err != nil || !tree.IsDir() {
		return false
	}
	marker, err := os.Lstat(path + ".ready")
	return err == nil && marker.Mode().IsRegular()
}

func (c *TreeCache) ListTrees() ([]string, error) {
	entries, err := os.ReadDir(c.baseDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	markers := make(map[string]struct{})
	for _, entry := range entries {
		if hash, ok := strings.CutSuffix(entry.Name(), ".ready"); ok && entry.Type().IsRegular() {
			markers[hash] = struct{}{}
		}
	}
	var hashes []string
	for _, entry := range entries {
		name := entry.Name()
		if _, ready := markers[name]; ready && entry.IsDir() && validTreeHash(name) {
			hashes = append(hashes, name)
		}
	}
	return hashes, nil
}

func (c *TreeCache) EnsureTree(ctx context.Context, treeHash string, tarReader io.Reader) (string, error) {
	if !validTreeHash(treeHash) {
		return "", fmt.Errorf("%w: invalid tree hash %q", domain.ErrInvalidArgument, treeHash)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := os.MkdirAll(c.baseDir, 0o755); err != nil {
		return "", err
	}
	tree := filepath.Join(c.baseDir, treeHash)
	lock, err := os.OpenFile(tree+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err := lockExclusiveContext(ctx, lock); err != nil {
		return "", err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)

	if err := ctx.Err(); err != nil {
		return "", err
	}
	if c.treeReady(tree) {
		return tree, nil
	}

	err = stageDirectory(ctx, tree, func(root *os.Root) error {
		if err := unpackTree(ctx, root, tarReader); err != nil {
			return err
		}
		// A previous writer may have exited between publishing the tree and its marker.
		if err := os.Remove(tree + ".ready"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return removeGeneratedTree(tree)
	})
	if err != nil {
		return "", err
	}
	marker, err := os.OpenFile(tree+".ready", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", errors.Join(err, removeGeneratedTree(tree))
	}
	return tree, marker.Close()
}

// archive/tar accepts a physical EOF between entries. Only its own EOF,
// after two zero blocks, proves the upload included the end marker.
type tarTrailerReader struct{ io.Reader }

func (r tarTrailerReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func unpackTree(ctx context.Context, root *os.Root, input io.Reader) error {
	archive := tar.NewReader(tarTrailerReader{bufio.NewReaderSize(contextReader{ctx, input}, 256<<10)})
	entries := make(map[string]struct{})
	tree := domain.NewLinkTree()
	dirModes := map[string]os.FileMode{".": 0o755}
	var dirs []string
	var makeDir func(string) error
	makeDir = func(name string) error {
		if _, ok := dirModes[name]; ok {
			return nil
		}
		if err := makeDir(filepath.Dir(name)); err != nil {
			return err
		}
		if err := root.Mkdir(name, 0o700); err != nil {
			return err
		}
		dirModes[name] = 0o755
		dirs = append(dirs, name)
		return nil
	}

	for {
		header, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if errors.Is(err, tar.ErrInsecurePath) {
				return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
			}
			return err
		}
		// Git emits a global PAX header when archiving a commit.
		if header.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name, err := localPath(filepath.FromSlash(header.Name))
		if err != nil {
			return err
		}
		if _, duplicate := entries[name]; duplicate {
			return fmt.Errorf("%w: duplicate tar path %q", domain.ErrInvalidArgument, header.Name)
		}
		entries[name] = struct{}{}
		mode := header.FileInfo().Mode().Perm()
		switch header.Typeflag {
		case tar.TypeDir:
			if name != "." {
				if err := tree.AddDir(name); err != nil {
					return err
				}
			}
			if err := makeDir(name); err != nil {
				return fmt.Errorf("tar directory %q: %w", name, err)
			}
			dirModes[name] = mode
		case tar.TypeReg, tar.TypeSymlink:
			if name == "." {
				return fmt.Errorf("%w: invalid tar path %q", domain.ErrInvalidArgument, header.Name)
			}
			if header.Typeflag == tar.TypeSymlink {
				err = tree.AddLink(name, header.Linkname)
			} else {
				err = tree.AddFile(name)
			}
			if err != nil {
				return err
			}
			if err := makeDir(filepath.Dir(name)); err != nil {
				return fmt.Errorf("tar parent for %q: %w", name, err)
			}
			if header.Typeflag == tar.TypeReg {
				if err := writeRegular(ctx, root, name, archive, mode); err != nil {
					return fmt.Errorf("tar file %q: %w", name, err)
				}
			}
		default:
			return fmt.Errorf("%w: unsupported tar entry %q (type %q)", domain.ErrInvalidArgument, name, header.Typeflag)
		}
	}

	// Delay symlinks so extraction never writes through one.
	if err := createTreeLinks(root, tree); err != nil {
		return err
	}
	for _, dir := range slices.Backward(dirs) {
		if err := root.Chmod(dir, dirModes[dir]); err != nil {
			return err
		}
	}
	return root.Chmod(".", dirModes["."])
}

// createTreeLinks checks the complete link graph, creates the links, and then
// checks the links that the file system resolves.
func createTreeLinks(root *os.Root, tree *domain.LinkTree) error {
	if err := tree.Check(nil); err != nil {
		return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
	}
	for _, name := range tree.Links() {
		if err := root.Symlink(tree.Target(name), name); err != nil {
			return fmt.Errorf("%w: tar symlink %q: %w", domain.ErrInvalidArgument, name, err)
		}
	}
	if err := tree.CheckRealized(root.FS()); err != nil {
		return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
	}
	return nil
}

func (c *TreeCache) MaterializeWorkdir(ctx context.Context, treeHash, destDir string) error {
	if !validTreeHash(treeHash) {
		return fmt.Errorf("%w: invalid tree hash %q", domain.ErrInvalidArgument, treeHash)
	}
	tree := filepath.Join(c.baseDir, treeHash)
	if !c.treeReady(tree) {
		return fmt.Errorf("%w: tree %s", domain.ErrNotFound, treeHash)
	}
	source, err := os.OpenRoot(tree)
	if err != nil {
		return err
	}
	defer source.Close()

	return stageDirectory(ctx, destDir, func(dest *os.Root) error {
		type entryMode struct {
			path string
			mode os.FileMode
		}
		var dirs, files []entryMode
		tree := domain.NewLinkTree()
		err := fs.WalkDir(source.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			switch {
			case entry.IsDir():
				dirs = append(dirs, entryMode{name, info.Mode().Perm()})
				if name == "." {
					return nil
				}
				if err := tree.AddDir(name); err != nil {
					return err
				}
				return dest.Mkdir(name, 0o700)
			case info.Mode().IsRegular():
				files = append(files, entryMode{name, info.Mode().Perm()})
				return tree.AddFile(name)
			case info.Mode()&os.ModeSymlink != 0:
				target, err := source.Readlink(name)
				if err != nil {
					return err
				}
				return tree.AddLink(name, target)
			default:
				return fmt.Errorf("%w: unsupported cached tree entry %q", domain.ErrInvalidArgument, name)
			}
		})
		if err != nil {
			return err
		}
		destDir, err := dest.Open(".")
		if err != nil {
			return err
		}
		defer destDir.Close()
		failures := make([]error, len(files))
		parallelFor(ctx, len(files), 8, func(i int) {
			entry := files[i]
			file, err := source.OpenFile(entry.path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
			if err != nil {
				failures[i] = err
				return
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil {
				failures[i] = err
				return
			}
			if !info.Mode().IsRegular() {
				failures[i] = fmt.Errorf("%w: unsupported cached tree entry %q", domain.ErrInvalidArgument, entry.path)
				return
			}
			failures[i] = cloneOrCopyFile(ctx, file, dest, destDir, entry.path, entry.mode)
		})
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, err := range failures {
			if err != nil {
				return err
			}
		}
		if err := createTreeLinks(dest, tree); err != nil {
			return err
		}
		for _, dir := range slices.Backward(dirs) {
			if err := dest.Chmod(dir.path, dir.mode); err != nil {
				return err
			}
		}
		return nil
	})
}
