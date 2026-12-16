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
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const giB = uint64(1024 * 1024 * 1024)

func TestComputeTargetGOGCWatermarks(t *testing.T) {
	threshold := 144 * giB // 160 GiB * 90%
	const minGC, maxGC uint32 = 30, 200

	t.Run("low memory allows high GOGC up to maxGOGC", func(t *testing.T) {
		// 30% of threshold (~43 GiB total, 35 GiB heap) -> rawGoGC > 200 -> clamped to maxGOGC (200)
		got := computeTargetGOGC(35*giB, 43*giB, threshold, minGC, maxGC, true)
		assert.Equal(t, maxGC, got)
	})

	t.Run("safe steady-state keeps GOGC in 80-100 instead of 46-52", func(t *testing.T) {
		// Production baseline: 101.6 GiB RSS / 91.9 GiB HeapInuse on 144 GiB threshold (70.6%)
		giBF := float64(giB)
		heapUse := uint64(91.9 * giBF)
		totalUse := uint64(101.6 * giBF)

		// Without GOMEMLIMIT (legacy behavior): squeezed to 46.
		legacy := computeTargetGOGC(heapUse, totalUse, threshold, minGC, maxGC, false)
		assert.Equal(t, uint32(46), legacy)

		// With GOMEMLIMIT active: stays relaxed in [80, 100].
		relaxed := computeTargetGOGC(heapUse, totalUse, threshold, minGC, maxGC, true)
		assert.GreaterOrEqual(t, relaxed, uint32(80))
		assert.LessOrEqual(t, relaxed, uint32(100))
		assert.Equal(t, uint32(92), relaxed)
	})

	t.Run("smooth monotonic taper across high watermarks", func(t *testing.T) {
		ratios := []float64{0.50, 0.65, 0.70, 0.75, 0.80, 0.85, 0.90, 0.95, 1.00, 1.05}
		prev := uint32(math.MaxUint32)
		for _, r := range ratios {
			total := uint64(r * float64(threshold))
			heap := uint64(0.90 * float64(total))
			got := computeTargetGOGC(heap, total, threshold, minGC, maxGC, true)
			assert.LessOrEqual(t, got, prev, "GOGC must be monotonically non-increasing as memory rises (ratio=%.2f)", r)
			assert.GreaterOrEqual(t, got, minGC)
			assert.LessOrEqual(t, got, maxGC)
			prev = got
		}
		// At 80% usage -> 80
		assert.Equal(t, uint32(80), computeTargetGOGC(uint64(0.75*float64(threshold)), uint64(0.80*float64(threshold)), threshold, minGC, maxGC, true))
		// At >= 100% usage -> minGC (30)
		assert.Equal(t, minGC, computeTargetGOGC(uint64(0.90*float64(threshold)), threshold, threshold, minGC, maxGC, true))
		assert.Equal(t, minGC, computeTargetGOGC(uint64(0.90*float64(threshold)), threshold+10*giB, threshold, minGC, maxGC, true))
	})

	t.Run("edge cases and bounds", func(t *testing.T) {
		// heapuse == 0 -> maxGC (no divide-by-zero)
		assert.Equal(t, maxGC, computeTargetGOGC(0, 10*giB, threshold, minGC, maxGC, true))
		// totaluse < heapuse -> no unsigned underflow
		assert.GreaterOrEqual(t, computeTargetGOGC(50*giB, 40*giB, threshold, minGC, maxGC, true), uint32(100))
		// maxGC tighter than 80 -> respects maxGC
		assert.Equal(t, uint32(75), computeTargetGOGC(90*giB, 100*giB, threshold, 30, 75, true))
		// minGC higher than 80 -> respects minGC
		assert.Equal(t, uint32(90), computeTargetGOGC(90*giB, 140*giB, threshold, 90, 200, true))
		// threshold == 0 -> defaultGOGC clamped
		defaultGOGC = 100
		assert.Equal(t, uint32(100), computeTargetGOGC(50*giB, 60*giB, 0, minGC, maxGC, true))
	})
}

func TestApplyMemoryLimit(t *testing.T) {
	threshold := 144 * giB

	t.Run("disabled when setter nil or threshold invalid", func(t *testing.T) {
		limit, active := applyMemoryLimit(threshold, nil)
		assert.False(t, active)
		assert.Equal(t, int64(math.MaxInt64), limit)

		called := false
		limit, active = applyMemoryLimit(0, func(v int64) int64 {
			called = true
			return math.MaxInt64
		})
		assert.False(t, active)
		assert.False(t, called)
		assert.Equal(t, int64(math.MaxInt64), limit)

		limit, active = applyMemoryLimit(uint64(math.MaxInt64)+1, func(v int64) int64 {
			called = true
			return math.MaxInt64
		})
		assert.False(t, active)
		assert.False(t, called)
		assert.Equal(t, int64(math.MaxInt64), limit)
	})

	t.Run("sets limit when runtime limit is unset", func(t *testing.T) {
		current := int64(math.MaxInt64)
		setter := func(v int64) int64 {
			prev := current
			if v >= 0 {
				current = v
			}
			return prev
		}
		applied, active := applyMemoryLimit(threshold, setter)
		assert.True(t, active)
		assert.Equal(t, int64(threshold), applied)
		assert.Equal(t, int64(threshold), current)
	})

	t.Run("preserves stricter operator-configured limit", func(t *testing.T) {
		stricter := int64(120 * giB)
		current := stricter
		setCalls := 0
		setter := func(v int64) int64 {
			prev := current
			if v >= 0 {
				setCalls++
				current = v
			}
			return prev
		}
		applied, active := applyMemoryLimit(threshold, setter)
		assert.True(t, active)
		assert.Equal(t, stricter, applied)
		assert.Equal(t, 0, setCalls)
	})

	t.Run("tightens looser existing limit", func(t *testing.T) {
		current := int64(200 * giB)
		setter := func(v int64) int64 {
			prev := current
			if v >= 0 {
				current = v
			}
			return prev
		}
		applied, active := applyMemoryLimit(threshold, setter)
		assert.True(t, active)
		assert.Equal(t, int64(threshold), applied)
		assert.Equal(t, int64(threshold), current)
	})
}

func TestRuntimeMetricsReflectGOGCAndGOMEMLIMITWithoutChangingGOMAXPROCS(t *testing.T) {
	origProcs := runtime.GOMAXPROCS(0)
	origLimit := debug.SetMemoryLimit(-1)
	origGOGC := debug.SetGCPercent(-1)
	defer func() {
		debug.SetMemoryLimit(origLimit)
		debug.SetGCPercent(origGOGC)
	}()

	// Reset debug limit to MaxInt64 for deterministic test.
	debug.SetMemoryLimit(math.MaxInt64)
	targetLimit := uint64(8 * giB)
	applied, active := applyMemoryLimit(targetLimit, debug.SetMemoryLimit)
	require.True(t, active)
	require.Equal(t, int64(targetLimit), applied)
	debug.SetGCPercent(92)

	samples := []metrics.Sample{
		{Name: "/gc/gogc:percent"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(samples)
	assert.Equal(t, uint64(92), samples[0].Value.Uint64())
	assert.Equal(t, targetLimit, samples[1].Value.Uint64())
	assert.Equal(t, origProcs, runtime.GOMAXPROCS(0), "gc_tuner must never modify GOMAXPROCS")
}
