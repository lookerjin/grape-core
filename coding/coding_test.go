package coding

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func expectedFileMode(t *testing.T, p string, unixWant os.FileMode) os.FileMode {
	t.Helper()
	if runtime.GOOS != "windows" {
		return unixWant
	}
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}

func TestPathBoundaryAndReplaceKeepsMode(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("alpha\nbeta\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	wantMode := expectedFileMode(t, filepath.Join(root, "a.txt"), 0o640)
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := Within(root, "../secret.txt"); err == nil {
		t.Fatal("expected escape rejection")
	}
	if _, err := Read(root, "link"); err == nil {
		t.Fatal("expected symlink rejection")
	}
	if err := Replace(root, "a.txt", "alpha", "ALPHA", 1); err != nil {
		t.Fatal(err)
	}
	got, err := Read(root, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got != "ALPHA\nbeta\n" {
		t.Fatalf("content %q", got)
	}
	info, err := os.Stat(filepath.Join(root, "a.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != wantMode {
		t.Fatalf("mode %o want %o", info.Mode().Perm(), wantMode)
	}
	hits, err := Search(root, "beta")
	if err != nil || len(hits) != 1 || hits[0].Path != "a.txt" {
		t.Fatalf("hits %#v err %v", hits, err)
	}
}

func TestReplacePreservesEncodingAndRefusesNonUTF8(t *testing.T) {
	root := t.TempDir()
	raw := []byte("\xef\xbb\xbfalpha\r\nbeta\r\n")
	path := filepath.Join(root, "notes.txt")
	if err := os.WriteFile(path, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	wantMode := expectedFileMode(t, path, 0o640)
	if err := Replace(root, "notes.txt", "alpha", "ALPHA", 1); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("\xef\xbb\xbfALPHA\r\nbeta\r\n")
	if string(got) != string(want) {
		t.Fatalf("bytes %q", got)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != wantMode {
		t.Fatalf("mode %o want %o", info.Mode().Perm(), wantMode)
	}
	binary := filepath.Join(root, "blob.bin")
	original := []byte{0xff, 0xfe, 'a', 'b'}
	if err := os.WriteFile(binary, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Replace(root, "blob.bin", "ab", "cd", 1); err == nil {
		t.Fatal("expected non-UTF-8 refusal")
	}
	after, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(original) {
		t.Fatalf("binary changed %v", after)
	}
}

func TestGitStatusDoesNotStage(t *testing.T) {
	root := t.TempDir()
	gitCmd(t, root, "init")
	gitCmd(t, root, "config", "user.email", "test@example.com")
	gitCmd(t, root, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(root, "keep.txt"), []byte("one\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, root, "add", "keep.txt")
	gitCmd(t, root, "commit", "-m", "init")
	if err := os.WriteFile(filepath.Join(root, "keep.txt"), []byte("two\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "other.txt"), []byte("leave\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	status, err := GitStatus(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status, "keep.txt") || !strings.Contains(status, "other.txt") {
		t.Fatalf("status %q", status)
	}
	for _, line := range strings.Split(strings.TrimRight(status, "\n"), "\n") {
		if line == "" {
			continue
		}
		if line[0] != ' ' && line[0] != '?' {
			t.Fatalf("line was staged: %q", line)
		}
	}
	diff, err := GitDiff(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(diff, "-one") || !strings.Contains(diff, "+two") {
		t.Fatalf("diff %s", diff)
	}
	again, err := GitStatus(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	if again != status {
		t.Fatalf("status changed after inspection\n%s\n%s", status, again)
	}
}

func gitCmd(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

func TestDomainRelativePathsAndBoundaryRejections(t *testing.T) {
	root := t.TempDir()
	rel := "nested/模型 data #1 %20.txt"
	if err := Save(root, rel, "hello\nneedle\n", false); err != nil {
		t.Fatal(err)
	}
	got, err := Read(root, rel)
	if err != nil || got != "hello\nneedle\n" {
		t.Fatalf("Read(%q) = %q, %v", rel, got, err)
	}
	entries, err := List(root, "nested")
	if err != nil || len(entries) != 1 || entries[0] != "模型 data #1 %20.txt" {
		t.Fatalf("List(nested) = %v, %v", entries, err)
	}
	hits, _, err := SearchLimited(root, "nested", "needle", SearchLimit{})
	if err != nil || len(hits) != 1 || hits[0].Path != rel {
		t.Fatalf("SearchLimited = %#v, %v", hits, err)
	}
	files, _, err := Match(root, "nested", "nested/*.txt")
	if err != nil || len(files) != 1 || files[0] != rel {
		t.Fatalf("Match = %#v, %v", files, err)
	}

	reject := []string{"/etc/passwd", "../escape.txt", "nested/../../escape.txt", filepath.Join(root, "a.txt")}
	if runtime.GOOS == "windows" {
		reject = append(reject, `C:\Windows\win.ini`, `C:relative.txt`, `\rooted.txt`, `\\server\share\file.txt`, "CON")
	}
	for _, bad := range reject {
		if _, err := cleanPath(bad); err == nil {
			t.Fatalf("cleanPath(%q) succeeded, want rejection", bad)
		}
	}
}
