package coding

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/lookerjin/grape-core/internal/redact"
	"github.com/pmezard/go-difflib/difflib"
)

const diffContextLines = 3

var errDiffTruncated = errors.New("diff truncated")

type limitWriter struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (w *limitWriter) Write(p []byte) (int, error) {
	if w.limit <= 0 {
		return w.buf.Write(p)
	}
	rem := w.limit - w.buf.Len()
	if rem <= 0 {
		w.truncated = true
		return 0, errDiffTruncated
	}
	if len(p) > rem {
		_, _ = w.buf.Write(p[:rem])
		w.truncated = true
		return rem, errDiffTruncated
	}
	return w.buf.Write(p)
}

// UnifiedDiff formats a unified diff between two UTF-8 file images using
// go-difflib. Identical images produce an empty string. When maxBytes > 0,
// writing stops once the cap is exceeded and the result is truncated at a
// UTF-8 rune boundary.
func UnifiedDiff(rel string, before, after FileImage, maxBytes int) (string, bool) {
	if before.Exists == after.Exists && bytes.Equal(before.Data, after.Data) {
		return "", false
	}
	slashPath := filepath.ToSlash(rel)
	fromFile := "a/" + slashPath
	if !before.Exists {
		fromFile = "/dev/null"
	}
	toFile := "b/" + slashPath
	if !after.Exists {
		toFile = "/dev/null"
	}
	aLines := splitUnifiedLines(string(before.Data))
	bLines := splitUnifiedLines(string(after.Data))
	if len(aLines) == 0 && len(bLines) == 0 {
		return redact.Truncate(fmt.Sprintf("--- %s\n+++ %s\n", fromFile, toFile), maxBytes)
	}
	var lw limitWriter
	if maxBytes > 0 {
		// Retain utf8.UTFMax extra bytes so truncation never splits a rune.
		lw.limit = maxBytes + utf8.UTFMax
	}
	err := difflib.WriteUnifiedDiff(&lw, difflib.UnifiedDiff{
		A:        aLines,
		B:        bLines,
		FromFile: fromFile,
		ToFile:   toFile,
		Context:  diffContextLines,
	})
	if err != nil && !errors.Is(err, errDiffTruncated) {
		return "", false
	}
	text, truncated := redact.Truncate(lw.buf.String(), maxBytes)
	return text, truncated || lw.truncated
}

// splitUnifiedLines splits s into newline-terminated lines without go-difflib's
// SplitLines quirk (which appends a phantom blank line after trailing '\n' and
// loses missing-trailing-newline distinctions).
func splitUnifiedLines(s string) []string {
	if s == "" {
		return nil
	}
	lines := strings.SplitAfter(s, "\n")
	if lines[len(lines)-1] == "" {
		return lines[:len(lines)-1]
	}
	lines[len(lines)-1] += "\n\\ No newline at end of file\n"
	return lines
}
