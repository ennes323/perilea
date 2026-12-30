package transport

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/ennes323/perilea/internal/domain"
)

const (
	MaxOutputListEntries   = 1000
	DefaultOutputTailLines = 20
	MaxOutputTailBytes     = 64 << 10
)

func ValidateOutputPath(path string) error {
	if path == "." || strings.ContainsAny(path, "\\\x00") || !fs.ValidPath(path) {
		return fmt.Errorf("%w: invalid relative output path %q", domain.ErrInvalidArgument, path)
	}
	return nil
}

func (req RunOutputTailRequest) Validate() error {
	if req.TailLines < 0 || req.MaxBytes < 0 {
		return fmt.Errorf("%w: tail and max_bytes must be nonnegative", domain.ErrInvalidArgument)
	}
	return ValidateOutputPath(req.Path)
}

// ReadOutputTail reads a single window ending at size. Zero selects the defaults
// (20 lines and 64 KiB). Larger byte budgets are clamped to 64 KiB. The caller
// sets RunID and Source. Only LF separates lines, and terminators are retained.
func ReadOutputTail(r io.ReaderAt, size int64, req RunOutputTailRequest) (RunOutputTailResponse, error) {
	if err := req.Validate(); err != nil {
		return RunOutputTailResponse{}, err
	}
	if size < 0 {
		return RunOutputTailResponse{}, fmt.Errorf("%w: negative file size", domain.ErrInvalidArgument)
	}
	lines, limit := req.TailLines, req.MaxBytes
	if lines == 0 {
		lines = DefaultOutputTailLines
	}
	if limit == 0 || limit > MaxOutputTailBytes {
		limit = MaxOutputTailBytes
	}
	start := max(0, size-int64(limit))
	data := make([]byte, size-start)
	if len(data) > 0 {
		if n, err := r.ReadAt(data, start); n != len(data) {
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return RunOutputTailResponse{}, err
		}
	}
	// A final LF ends the last line. It does not start an extra empty line.
	for i := len(data) - 2; i >= 0; i-- {
		if data[i] == '\n' {
			lines--
			if lines == 0 {
				data = data[i+1:]
				break
			}
		}
	}
	if start > 0 {
		for len(data) > 0 && !utf8.RuneStart(data[0]) {
			data = data[1:]
		}
	}
	return RunOutputTailResponse{
		Path: req.Path, NonEvidence: true, FileSize: size, Truncated: int64(len(data)) < size,
		Content: string(bytes.ToValidUTF8(data, []byte("?"))),
	}, nil
}

// FoldCarriageReturns collapses carriage-return progress frames within each line
// while preserving CRLF line endings as LF. Callers apply this client-side only
// right before display so stored logs and follow byte offsets remain untouched.
func FoldCarriageReturns(s string) string {
	return FoldCarriageReturnsMatching(s, nil)
}

// FoldCarriageReturnsMatching folds carriage-return frames like FoldCarriageReturns.
// When match is non-nil (for --grep output), it preserves the last frame on each
// line that matches the pattern, falling back to the raw line if no single frame
// matches alone so a grep hit never disappears behind a later non-matching frame.
func FoldCarriageReturnsMatching(s string, match *regexp.Regexp) string {
	if !strings.ContainsRune(s, '\r') {
		return s
	}
	var out strings.Builder
	out.Grow(len(s))
	for len(s) > 0 {
		nl := strings.IndexByte(s, '\n')
		var line string
		hasNL := nl >= 0
		if hasNL {
			line = s[:nl]
			s = s[nl+1:]
			line = strings.TrimSuffix(line, "\r")
		} else {
			line = s
			s = ""
		}
		if strings.ContainsRune(line, '\r') {
			parts := strings.Split(line, "\r")
			kept := ""
			matched := false
			for i := len(parts) - 1; i >= 0; i-- {
				if parts[i] == "" {
					continue
				}
				if match == nil || match.MatchString(parts[i]) {
					kept = parts[i]
					matched = true
					break
				}
			}
			if match == nil || matched {
				line = kept
			}
		}
		out.WriteString(line)
		if hasNL {
			out.WriteByte('\n')
		}
	}
	return out.String()
}
