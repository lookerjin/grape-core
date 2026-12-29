// Package paths resolves grape-core data directories.
package paths

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DataDir is the default root for sessions, plugins, and memory.
//
// Linux, macOS, and Windows all use ~/.grape-core under os.UserHomeDir.
func DataDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return dataDir(home)
}

func dataDir(home string) (string, error) {
	if strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("home dir is empty")
	}
	return filepath.Join(home, ".grape-core"), nil
}

// Expand cleans a path and expands a leading ~ to the user home directory.
func Expand(path string) (string, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", nil
	}
	if path == "~" || strings.HasPrefix(path, "~/") || strings.HasPrefix(path, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		if path == "~" {
			path = home
		} else {
			path = filepath.Join(home, path[2:])
		}
	}
	return filepath.Clean(path), nil
}
