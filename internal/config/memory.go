package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// CgroupMemoryMax is where a container finds its own memory limit (cgroup v2).
const CgroupMemoryMax = "/sys/fs/cgroup/memory.max"

// ResolveMemoryLimits turns MEMORY_LIMIT and READ_ONLY_MEMORY_LIMIT into values
// DuckDB accepts.
//
// Sizes ("998MiB") are returned as they are. MEMORY_LIMIT may instead be a
// percentage of the container's memory limit. It is then the share of the whole
// process: the read-only instance's part, a percentage of the container too and
// by default a quarter of the share, is taken out of it, not added to it.
//
// A percentage the container's limit is not known for is an error. Falling back
// to the machine's memory would hand out what belongs to everything else on it.
func ResolveMemoryLimits(main, readOnly string, readOnlyEnabled bool, limitFile string) (mainLimit, readOnlyLimit string, err error) {
	share, isPct, err := percentage("MEMORY_LIMIT", main)
	if err != nil {
		return "", "", err
	}
	roShare, roIsPct, err := percentage("READ_ONLY_MEMORY_LIMIT", readOnly)
	if err != nil {
		return "", "", err
	}
	if !isPct {
		if roIsPct {
			return "", "", errors.New("READ_ONLY_MEMORY_LIMIT can only be a percentage when MEMORY_LIMIT is one")
		}
		return main, readOnly, nil
	}

	raw, err := os.ReadFile(limitFile)
	if err != nil {
		return "", "", fmt.Errorf("MEMORY_LIMIT=%s needs the container's memory limit; set a size such as 1GiB instead: %w", main, err)
	}
	container, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return "", "", fmt.Errorf("MEMORY_LIMIT=%s needs a container memory limit and none is set; set one, or a size such as 1GiB", main)
	}
	mib := func(pct int64) int64 { return container / 100 * pct >> 20 }

	total, ro := mib(share), int64(0)
	if readOnlyEnabled {
		switch {
		case readOnly == "":
			ro = total / 4
		case !roIsPct:
			return "", "", fmt.Errorf("READ_ONLY_MEMORY_LIMIT=%s must be a percentage, because MEMORY_LIMIT is one", readOnly)
		case roShare >= share:
			return "", "", fmt.Errorf("READ_ONLY_MEMORY_LIMIT=%s is part of MEMORY_LIMIT=%s and must be smaller", readOnly, main)
		default:
			ro = mib(roShare)
		}
		readOnlyLimit = fmt.Sprintf("%dMiB", ro)
	}
	return fmt.Sprintf("%dMiB", total-ro), readOnlyLimit, nil
}

func percentage(name, value string) (pct int64, ok bool, err error) {
	digits, ok := strings.CutSuffix(strings.TrimSpace(value), "%")
	if !ok {
		return 0, false, nil
	}
	pct, err = strconv.ParseInt(digits, 10, 64)
	if err != nil || pct < 1 || pct > 100 {
		return 0, false, fmt.Errorf("%s=%s: want a whole percentage from 1%% to 100%%", name, value)
	}
	return pct, true, nil
}

// SpillLimits splits TempMaxMiB, the limit for the whole process, between the
// main and the read-only instance, which gets a quarter. 0 means no limit.
func (c *Config) SpillLimits() (mainMiB, readOnlyMiB int) {
	if c.ReadOnly == nil || c.TempMaxMiB == 0 {
		return c.TempMaxMiB, 0
	}
	return c.TempMaxMiB - c.TempMaxMiB/4, c.TempMaxMiB / 4
}
