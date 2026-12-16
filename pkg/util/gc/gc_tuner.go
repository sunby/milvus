// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
)

var (
	f    *finalizer
	once sync.Once

	defaultGOGC       int
	previousGOGC      uint32
	minGOGC           uint32
	maxGOGC           uint32
	memoryThreshold   uint64
	memoryLimitBytes  int64
	memoryLimitActive bool

	action func(uint32)
)

const (
	// Relaxed GOGC tuning thresholds when Go's native GOMEMLIMIT is active as
	// the OOM safety net:
	// - usageRatio <= 0.65: floor at 100 (allow rawGoGC up to maxGOGC)
	// - usageRatio in (0.65, 0.80]: smoothly taper floor from 100 down to 80
	// - usageRatio in (0.80, 1.00): smoothly taper floor from 80 down to minGOGC
	// - usageRatio >= 1.00: clamp to minGOGC
	gcRelaxedHighFloorRatio = 0.65
	gcRelaxedLowFloorRatio  = 0.80
	gcRelaxedHighFloor      = 100.0
	gcRelaxedLowFloor       = 80.0
)

type finalizer struct {
	ref *finalizerRef
}

type finalizerRef struct {
	parent *finalizer
}

// just a finializer to handle go gc
func finalizerHandler(f *finalizerRef) {
	optimizeGOGC()
	runtime.SetFinalizer(f, finalizerHandler)
}

func clampGOGC(val, minVal, maxVal uint32) uint32 {
	if maxVal < minVal {
		return minVal
	}
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

// computeTargetGOGC calculates the next GOGC percent from heap usage, total
// process/container memory usage, and the configured memory threshold.
// When memLimitActive is true (Go's native GOMEMLIMIT is set to threshold),
// GOGC stays relaxed in [80, 100] (or higher when utilization is low) across
// safe memory watermarks and tapers smoothly toward minGC as totaluse
// approaches threshold, avoiding unnecessary frequent GC cycles on large live heaps.
func computeTargetGOGC(heapuse, totaluse, threshold uint64, minGC, maxGC uint32, memLimitActive bool) uint32 {
	if threshold == 0 {
		return clampGOGC(uint32(defaultGOGC), minGC, maxGC)
	}
	if totaluse >= threshold {
		return minGC
	}
	if heapuse == 0 {
		return clampGOGC(maxGC, minGC, maxGC)
	}

	headroom := threshold - totaluse
	rawGoGC := math.Floor(float64(headroom) / float64(heapuse) * 100.0)
	if !memLimitActive {
		if rawGoGC < 0 {
			return minGC
		}
		if rawGoGC > float64(maxGC) {
			return clampGOGC(maxGC, minGC, maxGC)
		}
		return clampGOGC(uint32(rawGoGC), minGC, maxGC)
	}

	usageRatio := float64(totaluse) / float64(threshold)
	var floorGoGC float64
	switch {
	case usageRatio <= gcRelaxedHighFloorRatio:
		floorGoGC = gcRelaxedHighFloor
	case usageRatio <= gcRelaxedLowFloorRatio:
		t := (usageRatio - gcRelaxedHighFloorRatio) / (gcRelaxedLowFloorRatio - gcRelaxedHighFloorRatio)
		floorGoGC = gcRelaxedHighFloor - t*(gcRelaxedHighFloor-gcRelaxedLowFloor)
	default:
		t := (usageRatio - gcRelaxedLowFloorRatio) / (1.0 - gcRelaxedLowFloorRatio)
		minFloor := float64(minGC)
		if minFloor > gcRelaxedLowFloor {
			minFloor = gcRelaxedLowFloor
		}
		floorGoGC = gcRelaxedLowFloor - t*(gcRelaxedLowFloor-minFloor)
	}

	target := math.Floor(math.Max(rawGoGC, floorGoGC))
	if target < 0 {
		return minGC
	}
	if target > float64(maxGC) {
		return clampGOGC(maxGC, minGC, maxGC)
	}
	return clampGOGC(uint32(target), minGC, maxGC)
}

func applyMemoryLimit(threshold uint64, setMemoryLimit func(int64) int64) (int64, bool) {
	if setMemoryLimit == nil || threshold == 0 || threshold > math.MaxInt64 {
		return math.MaxInt64, false
	}
	target := int64(threshold)
	current := setMemoryLimit(-1)
	if current > 0 && current < target {
		// Preserve an explicitly stricter operator-configured GOMEMLIMIT.
		return current, true
	}
	setMemoryLimit(target)
	return target, true
}

func optimizeGOGC() {
	var m runtime.MemStats
	// This will trigger a STW so be careful
	runtime.ReadMemStats(&m)

	heapuse := m.HeapInuse
	totaluse := hardware.GetUsedMemoryCount()
	newGoGC := computeTargetGOGC(heapuse, totaluse, memoryThreshold, minGOGC, maxGOGC, memoryLimitActive)

	action(newGoGC)

	// currently we assume 20 ms as long gc pause
	if (m.PauseNs[(m.NumGC+255)%256] / uint64(time.Millisecond)) < 20 {
		mlog.Debug(context.TODO(), "GC Tune done", mlog.Uint32("previous GOGC", previousGOGC),
			mlog.Uint64("heapuse ", logutil.ToMB(heapuse)),
			mlog.Uint64("total memory", logutil.ToMB(totaluse)),
			mlog.Uint64("memoryThreshold", logutil.ToMB(memoryThreshold)),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive),
			mlog.Uint64("next GC", logutil.ToMB(m.NextGC)),
			mlog.Uint32("new GOGC", newGoGC),
			mlog.Duration("gc-pause", time.Duration(m.PauseNs[(m.NumGC+255)%256])),
			mlog.Uint64("gc-pause-end", m.PauseEnd[(m.NumGC+255)%256]),
		)
	} else {
		mlog.Warn(context.TODO(), "GC Tune done, and the gc is slow", mlog.Uint32("previous GOGC", previousGOGC),
			mlog.Uint64("heapuse ", logutil.ToMB(heapuse)),
			mlog.Uint64("total memory", logutil.ToMB(totaluse)),
			mlog.Uint64("memoryThreshold", logutil.ToMB(memoryThreshold)),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive),
			mlog.Uint64("next GC", logutil.ToMB(m.NextGC)),
			mlog.Uint32("new GOGC", newGoGC),
			mlog.Duration("gc-pause", time.Duration(m.PauseNs[(m.NumGC+255)%256])),
			mlog.Uint64("gc-pause-end", m.PauseEnd[(m.NumGC+255)%256]),
		)
	}
	previousGOGC = newGoGC
}

func NewTuner(targetPercent float64, minimumGOGCConfig uint32, maximumGOGCConfig uint32, fn func(uint322 uint32)) *finalizer {
	return NewTunerWithMemoryLimit(targetPercent, minimumGOGCConfig, maximumGOGCConfig, fn, nil)
}

func NewTunerWithMemoryLimit(targetPercent float64, minimumGOGCConfig uint32, maximumGOGCConfig uint32, fn func(uint32), setMemoryLimit func(int64) int64) *finalizer {
	once.Do(func() {
		// initiate GOGC parameter
		if envGOGC := os.Getenv("GOGC"); envGOGC != "" {
			n, err := strconv.Atoi(envGOGC)
			if err == nil {
				defaultGOGC = n
			}
		} else {
			// the default value of GOGC is 100 for now
			defaultGOGC = 100
		}
		action = fn
		minGOGC = minimumGOGCConfig
		maxGOGC = maximumGOGCConfig

		previousGOGC = uint32(defaultGOGC)

		totalMemory := hardware.GetMemoryCount()
		if totalMemory == 0 || targetPercent <= 0 || targetPercent > 1.0 || math.IsNaN(targetPercent) || math.IsInf(targetPercent, 0) {
			mlog.Warn(context.TODO(), "Failed to get valid memory count or targetPercent, disable gc auto tune",
				mlog.Int("Initial GoGC", defaultGOGC),
				mlog.Uint64("totalMemory", totalMemory),
				mlog.Float64("targetPercent", targetPercent))
			// noop
			action = func(uint32) {}
			memoryLimitBytes = math.MaxInt64
			memoryLimitActive = false
			return
		}
		memoryThreshold = uint64(float64(totalMemory) * targetPercent)
		memoryLimitBytes, memoryLimitActive = applyMemoryLimit(memoryThreshold, setMemoryLimit)
		mlog.Info(context.TODO(), "GC Helper initialized.", mlog.Uint32("Initial GoGC", previousGOGC),
			mlog.Uint32("minimumGOGC", minGOGC),
			mlog.Uint32("maximumGOGC", maxGOGC),
			mlog.Uint64("memoryThreshold", memoryThreshold),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive))
		f := &finalizer{}

		f.ref = &finalizerRef{parent: f}
		runtime.SetFinalizer(f.ref, finalizerHandler)
		f.ref = nil
	})
	return f
}
