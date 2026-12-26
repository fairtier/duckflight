//go:build duckdb_arrow

package server

import (
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
)

// SetReadOnlyEngineConstructor replaces how New boots the read-only instance,
// for tests in package server_test, and returns the function that restores it.
// Tests that use it must not run in parallel.
func SetReadOnlyEngineConstructor(f func(*config.Config) (*engine.Engine, error)) (restore func()) {
	old := newReadOnlyEngine
	newReadOnlyEngine = f
	return func() { newReadOnlyEngine = old }
}
