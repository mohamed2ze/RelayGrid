package migrations

import "embed"

// Files embeds all sequential SQL migrations so binaries and integration tests
// stay strictly synchronized with migrations/*.sql.
//
//go:embed *.sql
var Files embed.FS
