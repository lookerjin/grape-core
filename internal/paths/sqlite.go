package paths

import (
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
)

// SQLiteFileURI converts a native absolute database path into an escaped
// SQLite file: URI with rawQuery attached. Relative, drive-relative, and
// root-relative paths are rejected.
func SQLiteFileURI(path, rawQuery string) (string, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return "", fmt.Errorf("sqlite database path must be absolute")
	}
	return sqliteFileURI(filepath.ToSlash(path), rawQuery), nil
}

func sqliteFileURI(slashPath, rawQuery string) string {
	// Keep Windows drive letters (C:/...) in the URI path rather than the
	// authority. UNC paths (//host/share/...) already start with "/" and encode
	// with an empty authority (file:////host/share/...) accepted by SQLite.
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	u := url.URL{Scheme: "file", Path: slashPath, RawQuery: rawQuery}
	return u.String()
}
