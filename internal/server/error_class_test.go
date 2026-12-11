//go:build duckdb_arrow

package server

import (
	"errors"
	"fmt"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/stretchr/testify/require"
)

func TestErrorClass(t *testing.T) {
	quoting := &duckdb.Error{Msg: "Binder Error: no such column\n\nLINE 1: SELECT 'private'"}
	require.Equal(t, "Binder Error", errorClass(fmt.Errorf("prepare: %w", quoting)))
	require.Equal(t, "no handle", errorClass(errors.New("no handle")))
}
