package coding

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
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
	diff, trunc := UnifiedDiff(create.Path, create.Before, create.After, 0)
	if trunc || !strings.Contains(diff, "--- /dev/null\n+++ b/nested/new.txt\n@@ -0,0 +1 @@\n+hello\n") {
		t.Fatalf("unexpected create diff (trunc=%v):\n%s", trunc, diff)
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
	noopDiff, _ := UnifiedDiff(noop.Path, noop.Before, noop.After, 0)
	if err != nil || noop.Action != "noop" || noopDiff != "" {
		t.Fatalf("unexpected noop save: %+v err=%v", noop, err)
	}
	noopRep, err := dir.PlanReplace("nested/new.txt", "hello", "hello", 1)
	noopRepDiff, _ := UnifiedDiff(noopRep.Path, noopRep.Before, noopRep.After, 0)
	if err != nil || noopRep.Action != "noop" || noopRepDiff != "" {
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
	repDiff, _ := UnifiedDiff(rep.Path, rep.Before, rep.After, 0)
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

func TestUnifiedDiffEdgeCasesAndScale(t *testing.T) {
	// Missing trailing newline on both sides must not glue lines together.
	d, trunc := UnifiedDiff("noeol.txt",
		FileImage{Exists: true, Data: []byte("foo")},
		FileImage{Exists: true, Data: []byte("bar")},
		0,
	)
	want := "--- a/noeol.txt\n+++ b/noeol.txt\n@@ -1 +1 @@\n-foo\n\\ No newline at end of file\n+bar\n\\ No newline at end of file\n"
	if trunc || d != want {
		t.Fatalf("no-eol replace mismatch (trunc=%v):\ngot:\n%q\nwant:\n%q", trunc, d, want)
	}

	// Adding only a trailing newline must produce a real diff.
	d, trunc = UnifiedDiff("eol.txt",
		FileImage{Exists: true, Data: []byte("foo")},
		FileImage{Exists: true, Data: []byte("foo\n")},
		0,
	)
	if trunc || !strings.Contains(d, "-foo\n\\ No newline at end of file\n+foo\n") {
		t.Fatalf("eol-only change mismatch (trunc=%v):\n%s", trunc, d)
	}

	// Creating an empty file keeps headers.
	d, trunc = UnifiedDiff("empty.txt", FileImage{}, FileImage{Exists: true}, 0)
	if trunc || d != "--- /dev/null\n+++ b/empty.txt\n" {
		t.Fatalf("empty create diff (trunc=%v): %q", trunc, d)
	}

	// UTF-8 rune-safe truncation stops early on large diffs.
	largeA := strings.Repeat("旧内容line\n", 4000)
	largeB := strings.Repeat("新内容line\n", 4000)
	d, trunc = UnifiedDiff("utf8.txt",
		FileImage{Exists: true, Data: []byte(largeA)},
		FileImage{Exists: true, Data: []byte(largeB)},
		1024,
	)
	if !trunc || len(d) > 1024 || len(d) == 0 || !utf8.ValidString(d) {
		t.Fatalf("expected valid UTF-8 truncated diff <=1024, got len=%d trunc=%v valid=%v", len(d), trunc, utf8.ValidString(d))
	}

	// Large repetitive and adversarial inputs stay bounded in time and output size.
	base := strings.Repeat("a\n", 500000)
	mod0 := "b\n" + base[2:]
	d, trunc = UnifiedDiff("rep.txt",
		FileImage{Exists: true, Data: []byte(base)},
		FileImage{Exists: true, Data: []byte(mod0)},
		64<<10,
	)
	if !trunc || len(d) > 64<<10 {
		t.Fatalf("repetitive diff cap failed: len=%d trunc=%v", len(d), trunc)
	}

	var ab, bb strings.Builder
	for r := 0; r < 20; r++ {
		for i := 0; i < 2500; i++ {
			ab.WriteString("line-xxxx")
			ab.WriteByte(byte('0' + (i/1000)%10))
			ab.WriteByte(byte('0' + (i/100)%10))
			ab.WriteByte(byte('0' + (i/10)%10))
			ab.WriteByte(byte('0' + i%10))
			ab.WriteByte('\n')
		}
	}
	for r := 0; r < 20; r++ {
		for i := 2499; i >= 0; i-- {
			bb.WriteString("line-xxxx")
			bb.WriteByte(byte('0' + (i/1000)%10))
			bb.WriteByte(byte('0' + (i/100)%10))
			bb.WriteByte(byte('0' + (i/10)%10))
			bb.WriteByte(byte('0' + i%10))
			bb.WriteByte('\n')
		}
	}
	d, trunc = UnifiedDiff("adv.txt",
		FileImage{Exists: true, Data: []byte(ab.String())},
		FileImage{Exists: true, Data: []byte(bb.String())},
		64<<10,
	)
	if !trunc || len(d) > 64<<10 {
		t.Fatalf("adversarial diff cap failed: len=%d trunc=%v", len(d), trunc)
	}
}
