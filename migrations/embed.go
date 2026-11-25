// Package migrations lives at the repo root because go:embed cannot reach parent directories
// from cmd/<service>.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed payments/*.sql ledger/*.sql
var files embed.FS

func Payments() fs.FS { return sub("payments") }
func Ledger() fs.FS   { return sub("ledger") }

func sub(dir string) fs.FS {
	f, err := fs.Sub(files, dir)
	if err != nil {
		panic(err) // the directory is embedded at compile time
	}
	return f
}
