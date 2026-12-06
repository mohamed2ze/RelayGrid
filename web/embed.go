package web

import "embed"

// Dist embeds the compiled Vite + React Operator Console static bundle.
// Run `pnpm --dir web build` (or `make web-build`) before compiling relay-api.
//
//go:embed all:dist
var Dist embed.FS
