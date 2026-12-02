// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"strings"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Share of the container's memory limit given to the Go heap. The rest is for
// what the runtime does not count: goroutine stacks, the staging files' page
// cache charged to the container, and memory the collector has not returned.
const softMemoryLimitPercent = 65

// cgroup v1 reports "no limit" as a number near the top of the int64 range.
const cgroupV1Unlimited = 1 << 60

// SetMemoryLimitFromCgroup sets the Go soft memory limit from the container's
// memory limit, so the garbage collector works harder as the limit gets close
// and the node tracker knows when to evict. A GOMEMLIMIT in the environment
// is left in force. Without either, nothing is set and nothing is evicted.
func SetMemoryLimitFromCgroup() {
	if os.Getenv("GOMEMLIMIT") != "" {
		logger.Info("Go memory limit taken from GOMEMLIMIT", nil)
		return
	}
	limit, ok := cgroupMemoryLimit("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes")
	if !ok {
		logger.Info("No container memory limit found, nodes are not evicted under memory pressure", nil)
		return
	}
	soft := limit / 100 * softMemoryLimitPercent
	debug.SetMemoryLimit(int64(soft))
	logger.Info(fmt.Sprintf("Container memory limit %d bytes, Go memory limit set to %d bytes", limit, soft), nil)
}

// cgroupMemoryLimit returns the first limit found in paths: the cgroup v2
// file, then the v1 file.
func cgroupMemoryLimit(paths ...string) (uint64, bool) {
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		limit, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
		// cgroup v2 writes "max" for no limit, which does not parse.
		if err != nil || limit == 0 || limit >= cgroupV1Unlimited {
			return 0, false
		}
		return limit, true
	}
	return 0, false
}
