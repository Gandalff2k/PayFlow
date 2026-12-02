// Package migrations lives at the repo root because go:embed cannot reach parent directories
// from cmd/<service>.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed payments/*.sql ledger/*.sql billing/*.sql webhooks/*.sql antifraud/*.sql vault/*.sql disputes/*.sql settlement/*.sql
var files embed.FS

func Payments() fs.FS   { return sub("payments") }
func Ledger() fs.FS     { return sub("ledger") }
func Billing() fs.FS    { return sub("billing") }
func Webhooks() fs.FS   { return sub("webhooks") }
func Antifraud() fs.FS  { return sub("antifraud") }
func Vault() fs.FS      { return sub("vault") }
func Disputes() fs.FS   { return sub("disputes") }
func Settlement() fs.FS { return sub("settlement") }

func sub(dir string) fs.FS {
	f, err := fs.Sub(files, dir)
	if err != nil {
		panic(err) // the directory is embedded at compile time
	}
	return f
}
