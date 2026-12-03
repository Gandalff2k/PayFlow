package app

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The event store is append-only; SealLegacy is the one exception (stage 10, decision 3). Tests
// may rewrite events to build legacy data.
func TestOnlySealLegacyRewritesEvents(t *testing.T) {
	rewrite := regexp.MustCompile(`(?i)(UPDATE\s+events\b|DELETE\s+FROM\s+events\b)`)
	root := filepath.Join("..", "..", "..")
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // walks this repository only
		if err != nil {
			return err
		}
		for _, m := range rewrite.FindAllIndex(src, -1) {
			if filepath.Base(path) == "rebuild.go" && strings.Contains(string(src[:m[0]]), "func SealLegacy(") {
				continue
			}
			t.Errorf("%s rewrites the event store: %q", path, src[m[0]:m[1]])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
