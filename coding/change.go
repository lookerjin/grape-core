package coding

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// FileChange is the computed before and after state of one managed file write.
// Preview and execution share this calculation without modifying the workspace.
type FileChange struct {
	Root   string
	Path   string
	Action string
	Before FileImage
	After  FileImage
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

// PlanSave computes the target image for a UTF-8 save without writing to disk.
// On error, any already-resolved Root, Path, Before, or After fields remain
// populated so callers can report the exact target.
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
	if !utf8.ValidString(contents) {
		return change, fmt.Errorf("refusing to write non-UTF-8 content")
	}
	if before.Exists && !overwrite {
		return change, fmt.Errorf("file exists")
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
	if len(after.Data) > MaxImageBytes {
		return change, fmt.Errorf("%w: %d bytes", ErrImageTooLarge, MaxImageBytes)
	}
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
	if !utf8.ValidString(oldString) || !utf8.ValidString(newString) {
		return change, fmt.Errorf("refusing to write non-UTF-8 content")
	}
	if !before.Exists {
		return change, fmt.Errorf("file %s does not exist", name)
	}
	if !utf8.Valid(before.Data) {
		return change, fmt.Errorf("refusing to edit non-UTF-8 file %s", name)
	}
	text := string(before.Data)
	if !strings.Contains(text, oldString) {
		return change, fmt.Errorf("old string not found")
	}
	n := numReplacements
	if n <= 0 {
		n = 1
	}
	updated := strings.Replace(text, oldString, newString, n)
	after := FileImage{
		Exists: true,
		Data:   []byte(updated),
		Mode:   before.Mode,
	}
	change.After = after
	if len(after.Data) > MaxImageBytes {
		return change, fmt.Errorf("%w: %d bytes", ErrImageTooLarge, MaxImageBytes)
	}
	if before.Digest() == after.Digest() {
		change.Action = "noop"
	} else {
		change.Action = "replace"
	}
	return change, nil
}
