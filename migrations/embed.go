// Package migrations embeds the SQL schema so services can migrate on start-up
// without shipping the .sql files alongside the binary.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
