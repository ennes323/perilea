package domain

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// MaxSymlinkHops bounds the further links that resolving one tree link can follow.
const MaxSymlinkHops = 40

// ErrSymlinkLoop reports a link whose resolution follows more than MaxSymlinkHops links.
var ErrSymlinkLoop = errors.New("too many levels of symbolic links")

// SymlinkError identifies a tree link that does not resolve inside its tree.
type SymlinkError struct {
	Path   string
	Target string
	Err    error
}

func (e *SymlinkError) Error() string {
	return fmt.Sprintf("symlink %q -> %q: %v", e.Path, e.Target, e.Err)
}

func (e *SymlinkError) Unwrap() error { return e.Err }

// CheckConfinedSymlink checks that the link at the relative tree path resolves
// inside the tree. lookup returns the link text of a tree path, or "" for any
// other path, including a missing one. An absolute or escaping target returns
// ErrSymlinkEscapesRepo, and a cycle or an overlong chain returns ErrSymlinkLoop.
//
// The walk expands each link before it applies later components, so that a
// link in a target's prefix cannot change the directory that .. ascends from.
// Missing components stay in the walk, so a confined dangling target passes.
func CheckConfinedSymlink(path, target string, lookup func(string) (string, error)) error {
	parts, err := symlinkParts(filepath.Dir(path), target)
	if err != nil {
		return err
	}
	var current []string
	var hops int
	for len(parts) > 0 {
		part := parts[0]
		parts = parts[1:]
		switch part {
		case "", ".":
			continue
		case "..":
			if len(current) == 0 {
				return ErrSymlinkEscapesRepo
			}
			current = current[:len(current)-1]
			continue
		}
		next := filepath.Join(filepath.Join(current...), part)
		link, err := lookup(next)
		if err != nil {
			return err
		}
		if link == "" {
			current = append(current, part)
			continue
		}
		hops++
		if hops > MaxSymlinkHops {
			return fmt.Errorf("%w resolving %q", ErrSymlinkLoop, path)
		}
		prefix, err := symlinkParts(filepath.Join(current...), link)
		if err != nil {
			return err
		}
		parts = append(prefix, parts...)
		current = nil
	}
	return nil
}

func symlinkParts(dir, target string) ([]string, error) {
	// Trees must be portable across extraction directories and hosts.
	if filepath.IsAbs(target) || !filepath.IsLocal(filepath.Join(dir, target)) {
		return nil, ErrSymlinkEscapesRepo
	}
	sep := string(filepath.Separator)
	return strings.Split(dir+sep+target, sep), nil
}

// FSLinkReader returns a CheckConfinedSymlink lookup that reads links from
// fsys without following them. A missing path reads as "".
func FSLinkReader(fsys fs.FS) func(string) (string, error) {
	return func(path string) (string, error) {
		name := filepath.ToSlash(path)
		info, err := fs.Lstat(fsys, name)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return "", nil
		}
		if err != nil || info.Mode()&fs.ModeSymlink == 0 {
			return "", err
		}
		return fs.ReadLink(fsys, name)
	}
}

type treeEntryKind uint8

const (
	treeDir treeEntryKind = iota + 1
	treeFile
	treeLink
)

// LinkTree records the entries of a tree archive so that its complete link
// graph, forward references included, is checked before any link is created.
// Entry names are clean, local paths.
type LinkTree struct {
	kinds map[string]treeEntryKind
	links map[string]string
}

func NewLinkTree() *LinkTree {
	return &LinkTree{kinds: make(map[string]treeEntryKind), links: make(map[string]string)}
}

// AddDir records a directory. A directory can repeat.
func (t *LinkTree) AddDir(name string) error { return t.add(name, treeDir) }

// AddFile records a regular file.
func (t *LinkTree) AddFile(name string) error { return t.add(name, treeFile) }

// AddLink records a symbolic link and its link text.
func (t *LinkTree) AddLink(name, target string) error {
	if target == "" || strings.ContainsRune(target, 0) {
		return fmt.Errorf("%w: invalid symlink target for %q", ErrInvalidArgument, name)
	}
	if err := t.add(name, treeLink); err != nil {
		return err
	}
	t.links[name] = target
	return nil
}

func (t *LinkTree) add(name string, kind treeEntryKind) error {
	for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
		parent, ok := t.kinds[dir]
		if parent == treeDir {
			break
		}
		if ok {
			return fmt.Errorf("%w: tree entry %q is below a nondirectory %q", ErrInvalidArgument, name, dir)
		}
	}
	if existing, ok := t.kinds[name]; ok && (existing != treeDir || kind != treeDir) {
		return fmt.Errorf("%w: duplicate tree entry %q", ErrInvalidArgument, name)
	}
	for dir := filepath.Dir(name); dir != "." && t.kinds[dir] != treeDir; dir = filepath.Dir(dir) {
		t.kinds[dir] = treeDir
	}
	t.kinds[name] = kind
	return nil
}

// Links returns the recorded link names in order.
func (t *LinkTree) Links() []string {
	return slices.Sorted(maps.Keys(t.links))
}

// Target returns the link text of a recorded link.
func (t *LinkTree) Target(name string) string { return t.links[name] }

// Check checks every recorded link against the complete tree. outside reads
// paths that the tree does not record, such as entries that already exist at
// the destination. A nil outside treats such paths as missing.
func (t *LinkTree) Check(outside func(string) (string, error)) error {
	lookup := func(path string) (string, error) {
		if _, ok := t.kinds[path]; ok || outside == nil {
			return t.links[path], nil
		}
		return outside(path)
	}
	for _, name := range t.Links() {
		if err := CheckConfinedSymlink(name, t.links[name], lookup); err != nil {
			return &SymlinkError{Path: name, Target: t.links[name], Err: err}
		}
	}
	return nil
}

// CheckRealized checks every recorded link again against the links that fsys
// holds. The file system's own name lookup can equate spellings that the
// archive treated as distinct entries.
func (t *LinkTree) CheckRealized(fsys fs.FS) error {
	lookup := FSLinkReader(fsys)
	for _, name := range t.Links() {
		if err := CheckConfinedSymlink(name, t.links[name], lookup); err != nil {
			return &SymlinkError{Path: name, Target: t.links[name], Err: err}
		}
	}
	return nil
}
