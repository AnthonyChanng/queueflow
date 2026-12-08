package migrations

import (
	"io/fs"
	"testing"
)

// Versions are numbered from 1 without gaps, so the latest version equals the
// number of embedded files.
func TestLatestVersionMatchesEmbeddedFiles(t *testing.T) {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := LatestVersion()
	if err != nil || latest != int64(len(names)) || latest < 3 {
		t.Fatalf("LatestVersion() = %d, %v; %d files embedded", latest, err, len(names))
	}
}
