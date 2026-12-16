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

package task

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	mock "github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

func assertCooldownHeapValid(t *testing.T, h *runningCooldownHeap) {
	t.Helper()
	for i, e := range h.items {
		assert.Equal(t, i, e.heapIdx, "entry %d has stale heapIdx", e.id)
		assert.Equal(t, h.kind, e.queue, "entry %d has wrong queue kind", e.id)
		left := 2*i + 1
		if left < len(h.items) {
			assert.False(t, h.Less(left, i), "min-heap property violated at parent=%d left=%d", i, left)
		}
		right := 2*i + 2
		if right < len(h.items) {
			assert.False(t, h.Less(right, i), "min-heap property violated at parent=%d right=%d", i, right)
		}
	}
}

type stubPubTask struct {
	Task
	id int64
}

func (s *stubPubTask) GetTaskID() int64                           { return s.id }
func (s *stubPubTask) GetTaskType() taskcommon.Type               { return taskcommon.Index }
func (s *stubPubTask) GetTaskState() taskcommon.State             { return taskcommon.InProgress }
func (s *stubPubTask) SetTaskTime(taskcommon.TimeType, time.Time) {}
func (s *stubPubTask) GetTaskVersion() int64                      { return 0 }
func (s *stubPubTask) QueryTaskForPublication(session.Cluster) func() {
	return nil
}

type stubSyncTask struct {
	Task
	id int64
}

func (s *stubSyncTask) GetTaskID() int64                           { return s.id }
func (s *stubSyncTask) GetTaskType() taskcommon.Type               { return taskcommon.Compaction }
func (s *stubSyncTask) GetTaskState() taskcommon.State             { return taskcommon.InProgress }
func (s *stubSyncTask) SetTaskTime(taskcommon.TimeType, time.Time) {}
func (s *stubSyncTask) GetTaskVersion() int64                      { return 0 }

func TestRunningTaskIndex_ConcurrentOutOfOrderRescheduleNoImmediateSpill(t *testing.T) {
	idx := newRunningTaskIndex()
	base := time.Now()

	// Seed 1,024 background cooldown entries so the heap is non-trivial.
	const backgroundCount = 1024
	for id := int64(1); id <= backgroundCount; id++ {
		idx.Add(&stubPubTask{id: id})
	}
	_, bgPopped, total := idx.PopDue(base, backgroundCount, nil, nil)
	require.Equal(t, backgroundCount, total)
	require.Len(t, bgPopped, backgroundCount)
	for i, e := range bgPopped {
		idx.Reschedule(e, base.Add(time.Duration(i)*time.Microsecond), time.Second)
	}
	require.Zero(t, idx.pubImmediate.len)

	// Launch 128 concurrent workers calling Reschedule with intentionally
	// out-of-order microsecond timestamps (mimicking 128 checkPool goroutines
	// reading time.Now() before acquiring runningIndex.mu).
	const workers = 128
	workerEntries := make([]*runningEntry, workers)
	for i := 0; i < workers; i++ {
		workerEntries[i] = idx.Add(&stubPubTask{id: int64(backgroundCount + i + 1)})
	}
	_, wPopped, _ := idx.PopDue(base, workers, nil, nil)
	require.Len(t, wPopped, workers)

	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-startGate
			// Out-of-order jitter: reverse/scrambled microsecond offsets within [0, 500us].
			jitter := time.Duration((workers-1-i)*3%500) * time.Microsecond
			idx.Reschedule(workerEntries[i], base.Add(jitter), time.Second)
		}(i)
	}
	close(startGate)
	wg.Wait()

	// Every single entry must stay in pubCooldown; zero spill into pubImmediate.
	assert.Zero(t, idx.pubImmediate.len, "out-of-order concurrent Reschedule must never spill into pubImmediate")
	assert.Equal(t, backgroundCount+workers, idx.pubCooldown.Len())
	assertCooldownHeapValid(t, &idx.pubCooldown)

	// At base + 100ms (well before 1s cooldown), nothing may be popped early.
	_, early, _ := idx.PopDue(base.Add(100*time.Millisecond), backgroundCount+workers, nil, nil)
	assert.Empty(t, early, "entries must not be polled early before their 1s cooldown expires")

	// Once expired at base + 2s, entries pop in strictly non-decreasing (nextCheck, id) order.
	_, allDue, _ := idx.PopDue(base.Add(2*time.Second), backgroundCount+workers, nil, nil)
	require.Len(t, allDue, backgroundCount+workers)
	for i := 1; i < len(allDue); i++ {
		prev, cur := allDue[i-1], allDue[i]
		assert.False(t, cur.nextCheck.Before(prev.nextCheck),
			"pop order violated: %v before %v", prev.nextCheck, cur.nextCheck)
		if cur.nextCheck.Equal(prev.nextCheck) {
			assert.Less(t, prev.id, cur.id)
		}
	}
}

func TestRunningTaskIndex_ShortenedPollIntervalExactMinHeapOrder(t *testing.T) {
	idx := newRunningTaskIndex()
	base := time.Now()

	// Seed 100 entries with a long 10s poll interval.
	const longCount = 100
	for i := int64(1); i <= longCount; i++ {
		idx.Add(&stubPubTask{id: i})
	}
	_, poppedLong, total := idx.PopDue(base, longCount, nil, nil)
	require.Equal(t, longCount, total)
	require.Len(t, poppedLong, longCount)
	for i, e := range poppedLong {
		idx.Reschedule(e, base.Add(time.Duration(i)*10*time.Millisecond), 10*time.Second)
	}
	assertCooldownHeapValid(t, &idx.pubCooldown)

	// Dynamically shorten pollInterval to 1s for 250 tasks with scrambled timestamps.
	const shortCount = 250
	for i := 0; i < shortCount; i++ {
		idx.Add(&stubPubTask{id: int64(1000 + i)})
	}
	_, poppedShort, _ := idx.PopDue(base, shortCount, nil, nil)
	require.Len(t, poppedShort, shortCount)
	for i, e := range poppedShort {
		offset := time.Duration((shortCount-1-i)*2) * time.Millisecond
		idx.Reschedule(e, base.Add(offset), time.Second)
	}

	// Zero entries may spill into pubImmediate; all 350 entries live in the min-heap.
	assert.Zero(t, idx.pubImmediate.len, "shortened pollInterval must never spill entries into pubImmediate")
	assert.Equal(t, longCount+shortCount, idx.pubCooldown.Len())
	assertCooldownHeapValid(t, &idx.pubCooldown)

	// At base + 100ms (before 1s expires), zero entries may be popped early.
	_, early, _ := idx.PopDue(base.Add(100*time.Millisecond), longCount+shortCount, nil, nil)
	assert.Empty(t, early, "shortened tasks must not be popped early at 100ms")

	// At base + 2s, all 250 shortened tasks pop in strict nextCheck order;
	// none of the 10s entries are due yet.
	_, dueAt2s, _ := idx.PopDue(base.Add(2*time.Second), longCount+shortCount, nil, nil)
	require.Len(t, dueAt2s, shortCount)
	for i, e := range dueAt2s {
		assert.GreaterOrEqual(t, e.id, int64(1000), "10s entry must not be popped at 2s")
		if i > 0 {
			assert.False(t, e.nextCheck.Before(dueAt2s[i-1].nextCheck),
				"shortened entries must pop in strictly non-decreasing nextCheck order")
		}
	}
	assert.Equal(t, longCount, idx.pubCooldown.Len())

	// At base + 12s, all 100 long entries become due in strict nextCheck order.
	_, dueAt12s, _ := idx.PopDue(base.Add(12*time.Second), longCount+10, nil, nil)
	require.Len(t, dueAt12s, longCount)
	for i := 1; i < len(dueAt12s); i++ {
		assert.False(t, dueAt12s[i].nextCheck.Before(dueAt12s[i-1].nextCheck))
	}
}

func TestRunningTaskIndex_SyncNotStarvedWhenPublishSlotsFull(t *testing.T) {
	s := NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t)).(*globalTaskScheduler)
	defer s.Stop()
	s.publishSlots = make(chan struct{}, 1)
	// Saturate publishSlots completely (avail == 0).
	s.publishSlots <- struct{}{}
	defer func() { <-s.publishSlots }()

	// Enqueue thousands of PublishingTasks that are all immediately due.
	for id := int64(1); id <= 5000; id++ {
		s.Enqueue(&stubPubTask{id: id})
	}

	// Enqueue a non-PublishingTask (Compaction) after all PublishingTasks.
	var syncQueried atomic.Int32
	compaction := NewMockTask(t)
	compaction.EXPECT().GetTaskID().Return(int64(99999)).Maybe()
	compaction.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
	compaction.EXPECT().GetTaskState().Return(taskcommon.InProgress).Maybe()
	compaction.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	compaction.EXPECT().QueryTaskOnWorker(s.cluster).Run(func(session.Cluster) {
		syncQueried.Add(1)
	}).Once()
	s.Enqueue(compaction)

	s.check()
	assert.Equal(t, int32(1), syncQueried.Load(), "non-PublishingTask must run immediately even when publishSlots is full")
	assert.True(t, s.runningIndex.HasCooldown(99999))
	assert.Equal(t, 5000, s.runningIndex.pubImmediate.len, "PublishingTasks must not be popped when avail == 0")
}

func TestRunningTaskIndex_TryLockContentionRequeuesImmediate(t *testing.T) {
	t.Run("publishing task", func(t *testing.T) {
		s := NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()

		p := newPublicationTestTask(t, 1)
		s.Enqueue(p)

		// Hold s.mu.Lock(1) so checkPublishingEntry hits TryLock contention.
		s.mu.Lock(1)
		s.check()
		assert.Zero(t, p.queries, "contended task must not run QueryTaskForPublication")
		assert.Empty(t, s.publishSlots, "publish slot must be released on TryLock contention")
		assert.Equal(t, 1, s.runningIndex.pubImmediate.len, "contended task must return to pubImmediate")
		s.mu.Unlock(1)

		// Once lock is released, the next check immediately queries it.
		s.check()
		assert.Equal(t, 1, p.queries)
		assert.True(t, s.runningIndex.HasCooldown(1))
	})

	t.Run("sync non-publishing task", func(t *testing.T) {
		s := NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()

		var queries atomic.Int32
		compaction := NewMockTask(t)
		compaction.EXPECT().GetTaskID().Return(int64(2)).Maybe()
		compaction.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		compaction.EXPECT().GetTaskState().Return(taskcommon.InProgress).Maybe()
		compaction.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		compaction.EXPECT().QueryTaskOnWorker(s.cluster).Run(func(session.Cluster) {
			queries.Add(1)
		}).Once()
		s.Enqueue(compaction)

		// Hold s.mu.Lock(2) so sync check hits TryLock contention and requeues.
		s.mu.Lock(2)
		s.check()
		assert.Zero(t, queries.Load())
		assert.Equal(t, 1, s.runningIndex.syncImmediate.len, "contended sync task must return to syncImmediate")
		s.mu.Unlock(2)

		s.check()
		assert.Equal(t, int32(1), queries.Load())
		assert.True(t, s.runningIndex.HasCooldown(2))
	})
}

func TestRunningTaskIndex_StaleEntryFencing(t *testing.T) {
	idx := newRunningTaskIndex()
	old := idx.Add(&stubPubTask{id: 1})
	_, popped, _ := idx.PopDue(time.Now(), 10, nil, nil)
	require.Len(t, popped, 1)
	assert.Same(t, old, popped[0])

	// Remove and re-add under the same taskID before old callback completes.
	idx.Remove(1)
	fresh := idx.Add(&stubPubTask{id: 1})
	assert.False(t, idx.IsCurrent(1, old))
	assert.True(t, idx.IsCurrent(1, fresh))

	// Old entry RequeueImmediate / Reschedule must be strict no-ops.
	idx.RequeueImmediate(old)
	idx.Reschedule(old, time.Now(), time.Second)
	assert.Equal(t, 1, idx.Len())
	assert.Equal(t, 1, idx.pubImmediate.len)
	assert.Equal(t, 0, idx.pubCooldown.Len())
}

func TestRunningTaskIndex_ConcurrentLifecycle(t *testing.T) {
	idx := newRunningTaskIndex()
	const goroutines = 8
	const perWorker = 200

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			base := int64(gid * perWorker)
			for i := 0; i < perWorker; i++ {
				id := base + int64(i) + 1
				if gid%2 == 0 {
					idx.Add(&stubPubTask{id: id})
				} else {
					idx.Add(&stubSyncTask{id: id})
				}
				if i%4 == 0 {
					idx.Remove(id)
				}
			}
		}(g)
	}

	// Concurrent checker loop popping and rescheduling/requeueing.
	stop := make(chan struct{})
	var checkerWG sync.WaitGroup
	checkerWG.Add(1)
	go func() {
		defer checkerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				now := time.Now()
				syncs, pubs, _ := idx.PopDue(now, 32, nil, nil)
				for _, e := range syncs {
					idx.Reschedule(e, now, 5*time.Millisecond)
				}
				for i, e := range pubs {
					if i%2 == 0 {
						idx.RequeueImmediate(e)
					} else {
						idx.Reschedule(e, now, 5*time.Millisecond)
					}
				}
			}
		}
	}()

	wg.Wait()
	close(stop)
	checkerWG.Wait()

	// Remove all remaining IDs and verify zero leftovers.
	for g := 0; g < goroutines; g++ {
		base := int64(g * perWorker)
		for i := 0; i < perWorker; i++ {
			idx.Remove(base + int64(i) + 1)
		}
	}
	assert.Zero(t, idx.Len())
	assert.Zero(t, idx.syncImmediate.len)
	assert.Zero(t, idx.syncCooldown.Len())
	assert.Zero(t, idx.pubImmediate.len)
	assert.Zero(t, idx.pubCooldown.Len())
}
