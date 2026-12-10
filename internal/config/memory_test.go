package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveMemoryLimits(t *testing.T) {
	const small, big = "1610612736\n", "4294967296\n" // 1536Mi, 4Gi
	for _, tc := range []struct {
		name, main, ro string
		roOn           bool
		cgroup         string
		wantMain       string
		wantRO         string
		wantErr        bool
	}{
		{"percentage", "60%", "", false, small, "921MiB", "", false},
		{"percentage follows the container", "60%", "", false, big, "2457MiB", "", false},
		{"read-only share comes out of it", "60%", "", true, small, "691MiB", "230MiB", false},
		{"own read-only share too", "60%", "10%", true, small, "768MiB", "153MiB", false},
		{"unused read-only share", "60%", "10%", false, small, "921MiB", "", false},
		{"size", "998MiB", "", false, small, "998MiB", "", false},
		{"size, no container limit", "2GB", "", false, "max\n", "2GB", "", false},
		{"sizes are not split", "998MiB", "", true, small, "998MiB", "", false},
		{"two sizes", "998MiB", "256MiB", true, small, "998MiB", "256MiB", false},
		{"no container limit", "60%", "", false, "max\n", "", "", true},
		{"zero", "0%", "", false, small, "", "", true},
		{"over 100", "101%", "", false, small, "", "", true},
		{"not a number", "x%", "", false, small, "", "", true},
		{"read-only as large as the whole", "60%", "60%", true, small, "", "", true},
		{"mixed", "60%", "256MiB", true, small, "", "", true},
		{"mixed the other way", "998MiB", "10%", true, small, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := filepath.Join(t.TempDir(), "memory.max")
			if err := os.WriteFile(f, []byte(tc.cgroup), 0o600); err != nil {
				t.Fatal(err)
			}
			gotMain, gotRO, err := ResolveMemoryLimits(tc.main, tc.ro, tc.roOn, f)
			if gotMain != tc.wantMain || gotRO != tc.wantRO || (err != nil) != tc.wantErr {
				t.Errorf("got %q, %q, %v; want %q, %q, error %t", gotMain, gotRO, err, tc.wantMain, tc.wantRO, tc.wantErr)
			}
		})
	}

	absent := filepath.Join(t.TempDir(), "absent")
	if _, _, err := ResolveMemoryLimits("60%", "", false, absent); err == nil {
		t.Error("a percentage without a readable container limit must be an error")
	}
	if got, _, err := ResolveMemoryLimits("998MiB", "", false, absent); err != nil || got != "998MiB" {
		t.Errorf("a size must not need the container limit: %q, %v", got, err)
	}
}

func TestSpillLimitsStayWithinTheTotal(t *testing.T) {
	for _, total := range []int{0, 1, 7, 1536} {
		c := &Config{TempMaxMiB: total}
		if m, ro := c.SpillLimits(); m != total || ro != 0 {
			t.Errorf("one instance, %d MiB: %d, %d", total, m, ro)
		}
		c.ReadOnly = &ReadOnlyConfig{}
		if m, ro := c.SpillLimits(); m+ro != total {
			t.Errorf("two instances, %d MiB: %d + %d", total, m, ro)
		}
	}
}
