package coding

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPlanSaveAndReplace(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	// Create does not touch the workspace or create parent directories.
	create, err := dir.PlanSave("nested/new.txt", "hello\n", false)
	if err != nil {
		t.Fatalf("PlanSave create: %v", err)
	}
	if create.Action != "create" || create.Before.Exists || create.Before.Digest() != "absent" || string(create.After.Data) != "hello\n" {
		t.Fatalf("unexpected create plan: %+v", create)
	}
	if _, err := os.Stat(filepath.Join(root, "nested")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("PlanSave created parent dir: %v", err)
	}
	diff := UnifiedDiff(create.Path, create.Before, create.After)
	if !strings.Contains(diff, "--- /dev/null\n+++ b/nested/new.txt\n@@ -0,0 +1,1 @@\n+hello\n") {
		t.Fatalf("unexpected create diff:\n%s", diff)
	}

	if err := dir.ReplaceImage(create.Path, create.Before.Digest(), create.After); err != nil {
		t.Fatal(err)
	}

	// Overwrite false on existing file fails without changing file.
	if _, err := dir.PlanSave("nested/new.txt", "other\n", false); err == nil {
		t.Fatal("expected overwrite=false error")
	}

	// Noop save and replace.
	noop, err := dir.PlanSave("nested/new.txt", "hello\n", true)
	if err != nil || noop.Action != "noop" || UnifiedDiff(noop.Path, noop.Before, noop.After) != "" {
		t.Fatalf("unexpected noop save: %+v err=%v", noop, err)
	}
	noopRep, err := dir.PlanReplace("nested/new.txt", "hello", "hello", 1)
	if err != nil || noopRep.Action != "noop" || UnifiedDiff(noopRep.Path, noopRep.Before, noopRep.After) != "" {
		t.Fatalf("unexpected noop replace: %+v err=%v", noopRep, err)
	}

	// Replace computes exact diff and preserves mode.
	if err := os.Chmod(filepath.Join(root, "nested/new.txt"), 0o640); err != nil {
		t.Fatal(err)
	}
	rep, err := dir.PlanReplace("nested/new.txt", "hello", "world", 1)
	if err != nil || rep.Action != "replace" || rep.After.Mode.Perm() != 0o640 {
		t.Fatalf("unexpected replace plan: %+v err=%v", rep, err)
	}
	repDiff := UnifiedDiff(rep.Path, rep.Before, rep.After)
	if !strings.Contains(repDiff, "-hello\n+world\n") {
		t.Fatalf("unexpected replace diff:\n%s", repDiff)
	}

	// Stale ReplaceImage returns ErrFileChanged without touching the file.
	if err := os.WriteFile(filepath.Join(root, "nested/new.txt"), []byte("external\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := dir.ReplaceImage(rep.Path, rep.Before.Digest(), rep.After); !errors.Is(err, ErrFileChanged) {
		t.Fatalf("expected ErrFileChanged, got %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "nested/new.txt"))
	if err != nil || string(got) != "external\n" {
		t.Fatalf("external content overwritten: %q %v", got, err)
	}
}

func TestPlanRejectsOversizedAndInvalidInputs(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	oversized := strings.Repeat("a", MaxImageBytes+1)
	plan, err := dir.PlanSave("big.txt", oversized, true)
	if !errors.Is(err, ErrImageTooLarge) || plan.Path != "big.txt" || plan.Root != dir.Path() {
		t.Fatalf("expected ErrImageTooLarge with target metadata, got plan=%+v err=%v", plan, err)
	}
	if _, err := dir.PlanSave("../escape.txt", "x", true); err == nil {
		t.Fatal("expected escape error")
	}
	if _, err := dir.PlanSave("", "x", true); err == nil {
		t.Fatal("expected empty path error")
	}
	if _, err := dir.PlanSave("bad.txt", string([]byte{0xff, 0xfe}), true); err == nil {
		t.Fatal("expected non-UTF-8 error")
	}
}
