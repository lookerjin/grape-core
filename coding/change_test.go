package coding

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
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
	if create.Path != "nested/new.txt" || create.Action != "create" || create.Before.Exists || create.Before.Digest() != "absent" || string(create.After.Data) != "hello\n" {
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
	nestedFile := filepath.Join(root, "nested", "new.txt")
	if err := os.Chmod(nestedFile, 0o640); err != nil {
		t.Fatal(err)
	}
	wantMode := expectedFileMode(t, nestedFile, 0o640)
	rep, err := dir.PlanReplace("nested/new.txt", "hello", "world", 1)
	if err != nil || rep.Path != "nested/new.txt" || rep.Action != "replace" || rep.After.Mode.Perm() != wantMode {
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

func TestBoundedReplacedLenOverflowAndBoundaries(t *testing.T) {
	cases := []struct {
		name                         string
		base, oldL, newL, app, limit int
		wantLen                      int
		wantOK                       bool
	}{
		{"exact-fit-single", MaxImageBytes - 1, 1, 2, 1, MaxImageBytes, MaxImageBytes, true},
		{"over-by-one", MaxImageBytes, 1, 2, 1, MaxImageBytes, MaxImageBytes + 1, false},
		{"exact-fit-multi", MaxImageBytes - 6, 1, 3, 3, MaxImageBytes, MaxImageBytes, true},
		{"over-multi", MaxImageBytes - 6, 1, 3, 4, MaxImageBytes, MaxImageBytes + 2, false},
		{"shrink-at-limit", MaxImageBytes, 4, 1, 10, MaxImageBytes, MaxImageBytes - 30, true},
		{"equal-len-at-limit", MaxImageBytes, 3, 3, 100, MaxImageBytes, MaxImageBytes, true},
		{"overflow-maxint-delta", 10, 1, math.MaxInt, 2, MaxImageBytes, 0, false},
		{"overflow-maxint-applied", MaxImageBytes, 1, 1024, math.MaxInt, MaxImageBytes, 0, false},
		{"amplification-10GiB", MaxImageBytes, 1, 10*1024 + 1, MaxImageBytes, MaxImageBytes, MaxImageBytes + MaxImageBytes*10*1024, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotLen, gotOK := boundedReplacedLen(tc.base, tc.oldL, tc.newL, tc.app, tc.limit)
			if gotOK != tc.wantOK || gotLen != tc.wantLen {
				t.Fatalf("boundedReplacedLen(%d,%d,%d,%d,%d) = (%d,%v), want (%d,%v)",
					tc.base, tc.oldL, tc.newL, tc.app, tc.limit, gotLen, gotOK, tc.wantLen, tc.wantOK)
			}
		})
	}
}

func TestPlanRejectsAmplificationBeforeAllocation(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	// Non-overlapping count and numReplacements boundary:
	// "aaaa" has 2 non-overlapping matches of "aa" (not 3).
	nearCap := strings.Repeat("x", MaxImageBytes-4) + "aaaa"
	if err := os.WriteFile(filepath.Join(root, "overlap.txt"), []byte(nearCap), 0o644); err != nil {
		t.Fatal(err)
	}
	// Replace 1 of 2 matches with "aaa" (+1 byte -> MaxImageBytes+1) fails.
	if p, err := dir.PlanReplace("overlap.txt", "aa", "aaa", 0); !errors.Is(err, ErrImageTooLarge) || p.After.Data != nil || p.AfterBytes != MaxImageBytes+1 {
		t.Fatalf("expected non-positive numReplacements=1 to fail at +1 byte, got plan=%+v err=%v", p, err)
	}
	// Equal-length replace on 1 MiB file succeeds (both non-overlapping matches).
	if p, err := dir.PlanReplace("overlap.txt", "aa", "bb", 10); err != nil || len(p.After.Data) != MaxImageBytes || !strings.HasSuffix(string(p.After.Data), "bbbb") {
		t.Fatalf("equal-length replace at MaxImageBytes failed: err=%v len=%d", err, len(p.After.Data))
	}
	// Shrinking replace on 1 MiB file succeeds.
	if p, err := dir.PlanReplace("overlap.txt", "aa", "b", 10); err != nil || len(p.After.Data) != MaxImageBytes-2 || !strings.HasSuffix(string(p.After.Data), "bb") {
		t.Fatalf("shrinking replace at MaxImageBytes failed: err=%v len=%d", err, len(p.After.Data))
	}
	// numReplacements caps amplification: 2 matches, allow +1 byte on MaxImageBytes-1 file only if n=1.
	exactMinusOne := strings.Repeat("x", MaxImageBytes-5) + "aaaa"
	if err := os.WriteFile(filepath.Join(root, "cap.txt"), []byte(exactMinusOne), 0o644); err != nil {
		t.Fatal(err)
	}
	if p, err := dir.PlanReplace("cap.txt", "aa", "aaa", 1); err != nil || len(p.After.Data) != MaxImageBytes {
		t.Fatalf("n=1 exact boundary failed: err=%v len=%d", err, len(p.After.Data))
	}
	if p, err := dir.PlanReplace("cap.txt", "aa", "aaa", 2); !errors.Is(err, ErrImageTooLarge) || p.After.Data != nil || p.AfterBytes != MaxImageBytes+1 {
		t.Fatalf("n=2 over boundary expected ErrImageTooLarge without alloc: plan=%+v err=%v", p, err)
	}

	// Exact 1 MiB -> 2 MiB and 1 MiB -> ~10 GiB amplification must reject BEFORE allocating replacement output.
	oneMiB := strings.Repeat("a", MaxImageBytes)
	if err := os.WriteFile(filepath.Join(root, "amp.txt"), []byte(oneMiB), 0o644); err != nil {
		t.Fatal(err)
	}
	tenKiB := strings.Repeat("b", 10*1024)

	var m0, m1 runtime.MemStats
	// Measure baseline dir.Image allocation (io.ReadAll doubling for 1 MiB).
	runtime.GC()
	runtime.ReadMemStats(&m0)
	if _, err := dir.Image("amp.txt"); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&m1)
	baseAlloc := m1.TotalAlloc - m0.TotalAlloc

	runtime.GC()
	runtime.ReadMemStats(&m0)
	plan2M, err := dir.PlanReplace("amp.txt", "a", "aa", MaxImageBytes)
	runtime.ReadMemStats(&m1)
	alloc2M := m1.TotalAlloc - m0.TotalAlloc
	if !errors.Is(err, ErrImageTooLarge) || plan2M.After.Data != nil || plan2M.AfterBytes != 2*MaxImageBytes {
		t.Fatalf("1MiB->2MiB expected ErrImageTooLarge without After.Data: afterLen=%d afterBytes=%d err=%v", len(plan2M.After.Data), plan2M.AfterBytes, err)
	}
	if alloc2M > baseAlloc+(256<<10) {
		t.Fatalf("1MiB->2MiB allocated %d bytes over baseline %d bytes", alloc2M, baseAlloc)
	}

	runtime.GC()
	runtime.ReadMemStats(&m0)
	plan10G, err := dir.PlanReplace("amp.txt", "a", tenKiB, MaxImageBytes)
	runtime.ReadMemStats(&m1)
	alloc10G := m1.TotalAlloc - m0.TotalAlloc
	want10G := MaxImageBytes + MaxImageBytes*(len(tenKiB)-1)
	if !errors.Is(err, ErrImageTooLarge) || plan10G.After.Data != nil || plan10G.AfterBytes != want10G {
		t.Fatalf("1MiB->10GiB expected ErrImageTooLarge without After.Data: afterLen=%d afterBytes=%d want=%d err=%v", len(plan10G.After.Data), plan10G.AfterBytes, want10G, err)
	}
	if alloc10G > baseAlloc+(256<<10) {
		t.Fatalf("1MiB->10GiB amplified allocation: %d bytes vs baseline %d bytes", alloc10G, baseAlloc)
	}

	// PlanSave must also reject oversized contents BEFORE allocating []byte(contents).
	hugeSave := strings.Repeat("z", 4*MaxImageBytes)
	runtime.GC()
	runtime.ReadMemStats(&m0)
	planSave, err := dir.PlanSave("huge_save.txt", hugeSave, true)
	runtime.ReadMemStats(&m1)
	allocSave := m1.TotalAlloc - m0.TotalAlloc
	if !errors.Is(err, ErrImageTooLarge) || planSave.After.Data != nil || planSave.AfterBytes != len(hugeSave) {
		t.Fatalf("PlanSave over limit expected ErrImageTooLarge without After.Data: afterLen=%d afterBytes=%d err=%v", len(planSave.After.Data), planSave.AfterBytes, err)
	}
	if allocSave > 256<<10 {
		t.Fatalf("PlanSave allocated %d bytes for oversized new file (expected <256 KiB)", allocSave)
	}
	t.Logf("alloc evidence: image_baseline=%dB plan_replace_2MiB=%dB plan_replace_10GiB=%dB plan_save_4MiB=%dB",
		baseAlloc, alloc2M, alloc10G, allocSave)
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
