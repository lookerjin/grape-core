package memory

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestPutRecallAndIndex(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("practices/tests.md", "Run the focused package first."); err != nil {
		t.Fatal(err)
	}
	reject := []string{"../escape.md", "/etc/escape.md", "practices/../../escape.md"}
	if runtime.GOOS == "windows" {
		reject = append(reject, `C:\escape.md`, `C:escape.md`, `\escape.md`, `\\server\share\escape.md`)
	}
	for _, bad := range reject {
		if err := store.Put(bad, "no"); err == nil {
			t.Fatalf("expected escape rejection for %q", bad)
		}
	}
	hits, err := store.Recall("focused")
	if err != nil || len(hits) != 1 || hits[0].Path != "practices/tests.md" {
		t.Fatalf("%#v %v", hits, err)
	}
	indexPath := filepath.Join(store.Root(), "MEMORY.md")
	index, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(index), "practices/tests.md") {
		t.Fatalf("index %s", index)
	}
	if err := os.Remove(indexPath); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(store.Root()); err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(indexPath)
	if err != nil || !strings.Contains(string(again), "practices/tests.md") {
		t.Fatalf("rebuilt %s %v", again, err)
	}
}
