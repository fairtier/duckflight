//go:build duckdb_arrow

package server

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDecimalFromFloat(t *testing.T) {
	for _, tc := range []struct {
		v            float64
		width, scale int
		want         any // nil: refused
	}{
		{0, 38, 9, 0.0},
		{-12.5, 10, 2, -12.5},
		{0.1 + 0.2, 10, 2, 0.1 + 0.2}, // 17 digits, none of them in the scale
		{-124567900.123457, 38, 9, "-124567900.123457"},
		{2e12, 38, 9, "2000000000000"},
		// Too large for the type.
		{1e9, 18, 9, 1e9},
		{1 << 60, 10, 2, float64(1 << 60)},
		{math.Inf(1), 38, 9, math.Inf(1)},
		{9007199254740991, 38, 0, 9007199254740991.0},
		{9007199254740992, 38, 0, nil},
		{1234567890.1234567, 38, 9, nil},
		{9999999999999999.99, 18, 2, nil},
	} {
		got, err := decimalFromFloat(tc.v, tc.width, tc.scale)
		if tc.want == nil {
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", tc)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "%v", tc)
	}
}
