package model

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/mattn/go-sqlite3"
)

func TestRegistryDatabasePath(t *testing.T) {
	names := []string{"meta.db", "模型 data #1 %20.db"}
	if runtime.GOOS != "windows" {
		names = append(names, "query ? #1 %20.db")
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			o := Options{Scope: Scope{"app", "alice"}, Database: filepath.Join(t.TempDir(), name), Store: &MemoryStore{}}
			r, err := Open(o)
			if err != nil {
				t.Fatal(err)
			}
			c, err := r.AddEnv(t.Context(), Provider{"test", "https://example.com", Chat}, "label", "TEST_MODEL_KEY")
			closeErr := r.Close()
			if err != nil {
				t.Fatal(err)
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			// Open pre-creates an empty file even if SQLite writes to a different path.
			entries, err := os.ReadDir(filepath.Dir(o.Database))
			if err != nil || len(entries) != 1 || entries[0].Name() != name {
				t.Fatalf("database directory contains %v, %v; want only %q", entries, err, name)
			}
			info, err := os.Stat(o.Database)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() == 0 {
				t.Fatalf("SQLite did not write to %q", o.Database)
			}
			r, err = Open(o)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			got, err := r.List(t.Context())
			if err != nil || len(got) != 1 || got[0] != c {
				t.Fatalf("reopened registry returned %v, %v; want %v", got, err, c)
			}
		})
	}
}

func TestRegistryRejectsRelativeDatabase(t *testing.T) {
	if r, err := Open(Options{Scope: Scope{"app", "alice"}, Database: "relative.db", Store: &MemoryStore{}}); err == nil {
		r.Close()
		t.Fatal("accepted relative database path")
	}
}

func TestRegistrySQLiteOptions(t *testing.T) {
	r, err := Open(Options{Scope: Scope{"app", "alice"}, Database: filepath.Join(t.TempDir(), "meta.db"), Store: &MemoryStore{}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var timeout int
	if err := r.db.QueryRow("PRAGMA busy_timeout").Scan(&timeout); err != nil || timeout != 5000 {
		t.Fatalf("busy_timeout = %d, %v; want 5000", timeout, err)
	}
	// An immediate transaction reserves the writer before the first statement.
	tx, err := r.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	other, err := r.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.ExecContext(t.Context(), "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatal(err)
	}
	_, err = other.ExecContext(t.Context(), "BEGIN IMMEDIATE")
	var sqliteErr sqlite3.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code != sqlite3.ErrBusy {
		t.Fatalf("second BEGIN IMMEDIATE returned %v, want SQLITE_BUSY", err)
	}
}
