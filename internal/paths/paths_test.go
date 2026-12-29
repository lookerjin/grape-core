package paths

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDataDirUsesHomeAcrossPlatforms(t *testing.T) {
	home := t.TempDir()
	got, err := dataDir(home)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(home, ".grape-core")
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestDataDirFromUserHomeDir(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skipf("os.UserHomeDir unavailable: %v", err)
	}
	got, err := DataDir()
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(home, ".grape-core")
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestDataDirRejectsEmpty(t *testing.T) {
	if _, err := dataDir(""); err == nil {
		t.Fatal("expected error")
	}
	if _, err := dataDir("   "); err == nil {
		t.Fatal("expected error for whitespace")
	}
}

func TestSQLiteFileURI(t *testing.T) {
	t.Run("rejects_relative_and_empty", func(t *testing.T) {
		for _, bad := range []string{"", "   ", "relative.db", filepath.Join("nested", "meta.db")} {
			if got, err := SQLiteFileURI(bad, "_busy_timeout=5000"); err == nil {
				t.Fatalf("SQLiteFileURI(%q) = %q, want error", bad, got)
			}
		}
	})

	t.Run("formats_unix_windows_drive_and_unc_paths", func(t *testing.T) {
		cases := []struct {
			name      string
			slashPath string
			query     string
			want      string
		}{
			{
				name:      "unix_special",
				slashPath: "/tmp/模型 data #1 ? %20.db",
				query:     "_busy_timeout=5000&_txlock=immediate",
				want:      "file:///tmp/%E6%A8%A1%E5%9E%8B%20data%20%231%20%3F%20%2520.db?_busy_timeout=5000&_txlock=immediate",
			},
			{
				name:      "windows_drive",
				slashPath: "C:/Users/alice/模型 data #1 %20.db",
				query:     "_busy_timeout=5000&_foreign_keys=on",
				want:      "file:///C:/Users/alice/%E6%A8%A1%E5%9E%8B%20data%20%231%20%2520.db?_busy_timeout=5000&_foreign_keys=on",
			},
			{
				name:      "windows_unc",
				slashPath: "//fileserver/share/grape data #1.db",
				query:     "_busy_timeout=5000&_txlock=immediate",
				want:      "file:////fileserver/share/grape%20data%20%231.db?_busy_timeout=5000&_txlock=immediate",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := sqliteFileURI(tc.slashPath, tc.query)
				if got != tc.want {
					t.Fatalf("got %q want %q", got, tc.want)
				}
			})
		}
	})

	t.Run("native_temp_dir", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "模型 data #1 %20.db")
		got, err := SQLiteFileURI(dbPath, "_busy_timeout=5000&_foreign_keys=on")
		if err != nil {
			t.Fatal(err)
		}
		want := sqliteFileURI(filepath.ToSlash(dbPath), "_busy_timeout=5000&_foreign_keys=on")
		if got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	})
}
