package coding

import (
	"bytes"
	"fmt"
	"math"
	"unicode/utf8"
)

// FileChange is the computed before and after state of one managed file write.
// Preview and execution share this calculation without modifying the workspace.
type FileChange struct {
	Root       string
	Path       string
	Action     string
	Before     FileImage
	After      FileImage
	AfterBytes int
}

func cleanFileRel(rel string) (string, error) {
	name, err := cleanRel(rel)
	if err != nil {
		return "", err
	}
	if name == "." {
		return "", fmt.Errorf("file path is required")
	}
	return name, nil
}

// boundedReplacedLen computes the exact byte length after applied
// non-overlapping replacements of oldLen with newLen in a baseLen-byte input,
// and reports whether it stays within maxBytes without risking integer
// overflow. When the projected length exceeds math.MaxInt, projected is 0.
func boundedReplacedLen(baseLen, oldLen, newLen, applied, maxBytes int) (projected int, ok bool) {
	if baseLen > maxBytes {
		return 0, false
	}
	if applied <= 0 || newLen == oldLen {
		return baseLen, true
	}
	if newLen < oldLen {
		shrink := oldLen - newLen
		if applied > baseLen/shrink {
			return 0, true
		}
		return baseLen - applied*shrink, true
	}
	delta := newLen - oldLen
	avail := maxBytes - baseLen
	if applied > avail/delta {
		if applied <= (math.MaxInt-baseLen)/delta {
			return baseLen + applied*delta, false
		}
		return 0, false
	}
	return baseLen + applied*delta, true
}

// PlanSave computes the target image for a UTF-8 save without writing to disk.
// On error, any already-resolved Root, Path, Before, or AfterBytes fields
// remain populated so callers can report the exact target without allocating
// oversized payloads.
func (r *Directory) PlanSave(rel, contents string, overwrite bool) (FileChange, error) {
	change := FileChange{Root: r.Path()}
	name, err := cleanFileRel(rel)
	if err != nil {
		return change, err
	}
	change.Path = name
	before, err := r.Image(name)
	if err != nil {
		return change, err
	}
	change.Before = before
	if before.Exists && !overwrite {
		return change, fmt.Errorf("file exists")
	}
	if len(contents) > MaxImageBytes {
		change.AfterBytes = len(contents)
		return change, fmt.Errorf("%w: %d bytes", ErrImageTooLarge, MaxImageBytes)
	}
	if !utf8.ValidString(contents) {
		return change, fmt.Errorf("refusing to write non-UTF-8 content")
	}
	if before.Exists && !utf8.Valid(before.Data) {
		return change, fmt.Errorf("refusing to overwrite non-UTF-8 file %s", name)
	}
	mode := before.Mode
	if !before.Exists {
		mode = 0o644
	}
	after := FileImage{
		Exists: true,
		Data:   []byte(contents),
		Mode:   mode,
	}
	change.After = after
	change.AfterBytes = len(after.Data)
	switch {
	case !before.Exists:
		change.Action = "create"
	case before.Digest() == after.Digest():
		change.Action = "noop"
	default:
		change.Action = "overwrite"
	}
	return change, nil
}

// PlanReplace computes the target image for a UTF-8 substring replacement
// without writing to disk. A non-positive numReplacements means one.
// Output length is checked against MaxImageBytes before allocating the
// replaced payload.
func (r *Directory) PlanReplace(rel, oldString, newString string, numReplacements int) (FileChange, error) {
	change := FileChange{Root: r.Path()}
	name, err := cleanFileRel(rel)
	if err != nil {
		return change, err
	}
	change.Path = name
	before, err := r.Image(name)
	if err != nil {
		return change, err
	}
	change.Before = before
	if oldString == "" {
		return change, fmt.Errorf("empty old string")
	}
	if len(oldString) <= MaxImageBytes && !utf8.ValidString(oldString) {
		return change, fmt.Errorf("refusing to write non-UTF-8 content")
	}
	if !before.Exists {
		return change, fmt.Errorf("file %s does not exist", name)
	}
	if !utf8.Valid(before.Data) {
		return change, fmt.Errorf("refusing to edit non-UTF-8 file %s", name)
	}
	if len(oldString) > len(before.Data) {
		return change, fmt.Errorf("old string not found")
	}
	oldBytes := []byte(oldString)
	matches := bytes.Count(before.Data, oldBytes)
	if matches == 0 {
		return change, fmt.Errorf("old string not found")
	}
	n := numReplacements
	if n <= 0 {
		n = 1
	}
	applied := min(matches, n)
	afterLen, ok := boundedReplacedLen(len(before.Data), len(oldString), len(newString), applied, MaxImageBytes)
	if !ok {
		change.AfterBytes = afterLen
		return change, fmt.Errorf("%w: %d bytes", ErrImageTooLarge, MaxImageBytes)
	}
	if !utf8.ValidString(newString) {
		return change, fmt.Errorf("refusing to write non-UTF-8 content")
	}
	updated := bytes.Replace(before.Data, oldBytes, []byte(newString), n)
	if len(updated) > MaxImageBytes {
		change.AfterBytes = len(updated)
		return change, fmt.Errorf("%w: %d bytes", ErrImageTooLarge, MaxImageBytes)
	}
	after := FileImage{
		Exists: true,
		Data:   updated,
		Mode:   before.Mode,
	}
	change.After = after
	change.AfterBytes = len(after.Data)
	if before.Digest() == after.Digest() {
		change.Action = "noop"
	} else {
		change.Action = "replace"
	}
	return change, nil
}
