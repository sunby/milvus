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
	"container/heap"
	"sync"
	"time"
)

type runningQueueKind uint8

const (
	runningQueueNone runningQueueKind = iota
	runningQueueSyncImmediate
	runningQueueSyncCooldown
	runningQueuePubImmediate
	runningQueuePubCooldown
)

// runningEntry is the intrusive node stored in runningTaskIndex.
// Pointer identity (*runningEntry) fences stale check/publication callbacks
// against removed or re-registered tasks with the same task ID.
type runningEntry struct {
	id            int64
	task          Task
	publisher     PublishingTask // non-nil iff unwrapped task implements PublishingTask
	nextCheck     time.Time
	inFlightCheck bool

	queue   runningQueueKind
	prev    *runningEntry
	next    *runningEntry
	heapIdx int
}

type runningList struct {
	head *runningEntry
	tail *runningEntry
	len  int
	kind runningQueueKind
}

func (l *runningList) pushBack(e *runningEntry) {
	e.prev = l.tail
	e.next = nil
	if l.tail != nil {
		l.tail.next = e
	} else {
		l.head = e
	}
	l.tail = e
	e.queue = l.kind
	l.len++
}

func (l *runningList) remove(e *runningEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.prev = nil
	e.next = nil
	e.queue = runningQueueNone
	l.len--
}

func (l *runningList) popFront() *runningEntry {
	e := l.head
	if e == nil {
		return nil
	}
	l.remove(e)
	return e
}

// runningCooldownHeap is an intrusive min-heap ordered by (nextCheck, id).
// Using a min-heap instead of a monotonic FIFO preserves exact nextCheck
// ordering under concurrent out-of-order timestamps and dynamic queryPollInterval
// shortening without ever spilling entries into the immediate queue.
type runningCooldownHeap struct {
	items []*runningEntry
	kind  runningQueueKind
}

func (h *runningCooldownHeap) Len() int { return len(h.items) }

func (h *runningCooldownHeap) Less(i, j int) bool {
	ti := h.items[i].nextCheck
	tj := h.items[j].nextCheck
	if !ti.Equal(tj) {
		return ti.Before(tj)
	}
	return h.items[i].id < h.items[j].id
}

func (h *runningCooldownHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].heapIdx = i
	h.items[j].heapIdx = j
}

func (h *runningCooldownHeap) Push(x any) {
	e := x.(*runningEntry)
	e.heapIdx = len(h.items)
	e.queue = h.kind
	h.items = append(h.items, e)
}

func (h *runningCooldownHeap) Pop() any {
	old := h.items
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.heapIdx = -1
	e.queue = runningQueueNone
	h.items = old[:n-1]
	return e
}

// runningTaskIndex replaces the full-snapshot runningTasks map, nextChecks map,
// and resumeCheckID cursor with isolated immediate FIFO queues and intrusive
// cooldown min-heaps separated by task family (non-PublishingTask vs PublishingTask).
//
// Locking invariant: mu is a strict leaf lock. No external locks (such as s.mu),
// Task interface methods, or RPCs may be invoked while mu is held.
type runningTaskIndex struct {
	mu   sync.Mutex
	byID map[int64]*runningEntry

	// Non-PublishingTask queues (e.g. Compaction, Stats, Import). Always
	// drained independently so a large PublishingTask backlog never starves them.
	syncImmediate runningList
	syncCooldown  runningCooldownHeap

	// PublishingTask queues (e.g. Index). Popped up to available publishSlots.
	pubImmediate runningList
	pubCooldown  runningCooldownHeap
}

func newRunningTaskIndex() *runningTaskIndex {
	return &runningTaskIndex{
		byID:          make(map[int64]*runningEntry),
		syncImmediate: runningList{kind: runningQueueSyncImmediate},
		syncCooldown:  runningCooldownHeap{kind: runningQueueSyncCooldown},
		pubImmediate:  runningList{kind: runningQueuePubImmediate},
		pubCooldown:   runningCooldownHeap{kind: runningQueuePubCooldown},
	}
}

func (r *runningTaskIndex) queuesFor(e *runningEntry) (immediate *runningList, cooldown *runningCooldownHeap) {
	if e.publisher != nil {
		return &r.pubImmediate, &r.pubCooldown
	}
	return &r.syncImmediate, &r.syncCooldown
}

func (r *runningTaskIndex) detachLocked(e *runningEntry) {
	switch e.queue {
	case runningQueueSyncImmediate:
		r.syncImmediate.remove(e)
	case runningQueuePubImmediate:
		r.pubImmediate.remove(e)
	case runningQueueSyncCooldown:
		if e.heapIdx >= 0 {
			heap.Remove(&r.syncCooldown, e.heapIdx)
		}
	case runningQueuePubCooldown:
		if e.heapIdx >= 0 {
			heap.Remove(&r.pubCooldown, e.heapIdx)
		}
	}
}

// Add registers task as running and places it at the tail of its immediate FIFO
// queue so newly dispatched tasks are polled on the next check tick.
func (r *runningTaskIndex) Add(task Task) *runningEntry {
	id := task.GetTaskID()
	publisher, _ := unwrapScheduledTask(task).(PublishingTask)
	entry := &runningEntry{
		id:        id,
		task:      task,
		publisher: publisher,
		heapIdx:   -1,
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if old, exists := r.byID[id]; exists {
		r.detachLocked(old)
		old.inFlightCheck = false
	}
	r.byID[id] = entry
	imm, _ := r.queuesFor(entry)
	imm.pushBack(entry)
	return entry
}

// Remove deletes taskID from the running index and unlinks it from any queue or heap.
func (r *runningTaskIndex) Remove(taskID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.byID[taskID]
	if !ok {
		return
	}
	r.detachLocked(e)
	e.inFlightCheck = false
	delete(r.byID, taskID)
}

func (r *runningTaskIndex) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return len(r.byID)
}

func (r *runningTaskIndex) Contain(taskID int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	_, ok := r.byID[taskID]
	return ok
}

func (r *runningTaskIndex) Get(taskID int64) (Task, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.byID[taskID]
	if !ok {
		return nil, false
	}
	return e.task, true
}

func (r *runningTaskIndex) getEntry(taskID int64) (*runningEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.byID[taskID]
	return e, ok
}

// IsCurrent reports whether entry is still the live registration for taskID.
func (r *runningTaskIndex) IsCurrent(taskID int64, entry *runningEntry) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.byID[taskID] == entry
}

// HasCooldown reports whether taskID is currently tracked with a non-zero nextCheck.
func (r *runningTaskIndex) HasCooldown(taskID int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.byID[taskID]
	return ok && !e.nextCheck.IsZero()
}

// MarkDueNow moves a non-in-flight running entry to its immediate queue so the
// next check tick polls it without waiting for cooldown.
func (r *runningTaskIndex) MarkDueNow(taskID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.byID[taskID]
	if !ok || e.inFlightCheck {
		return
	}
	r.detachLocked(e)
	e.nextCheck = time.Time{}
	imm, _ := r.queuesFor(e)
	imm.pushBack(e)
}

// PopDue pops all due non-PublishingTask entries and up to maxPub due
// PublishingTask entries into the caller-provided buffers, marking each popped
// entry inFlightCheck=true.
//
// When maxPub == 0, PublishingTask queues are not inspected at all (O(1)).
func (r *runningTaskIndex) PopDue(
	now time.Time,
	maxPub int,
	syncOut []*runningEntry,
	pubOut []*runningEntry,
) ([]*runningEntry, []*runningEntry, int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	total := len(r.byID)
	if total == 0 {
		return syncOut, pubOut, 0
	}

	// Step 1: drain all due non-PublishingTask entries first so they are never
	// starved by a large PublishingTask backlog.
	for r.syncImmediate.head != nil {
		e := r.syncImmediate.popFront()
		e.inFlightCheck = true
		syncOut = append(syncOut, e)
	}
	for r.syncCooldown.Len() > 0 && !now.Before(r.syncCooldown.items[0].nextCheck) {
		e := heap.Pop(&r.syncCooldown).(*runningEntry)
		e.inFlightCheck = true
		syncOut = append(syncOut, e)
	}

	// Step 2: pop up to maxPub due PublishingTask entries.
	if maxPub > 0 {
		for len(pubOut) < maxPub && r.pubImmediate.head != nil {
			e := r.pubImmediate.popFront()
			e.inFlightCheck = true
			pubOut = append(pubOut, e)
		}
		for len(pubOut) < maxPub && r.pubCooldown.Len() > 0 && !now.Before(r.pubCooldown.items[0].nextCheck) {
			e := heap.Pop(&r.pubCooldown).(*runningEntry)
			e.inFlightCheck = true
			pubOut = append(pubOut, e)
		}
	}

	return syncOut, pubOut, total
}

// RequeueImmediate returns an in-flight entry to the tail of its immediate FIFO
// queue (e.g. after TryLock contention or scheduler stop) if it is still live.
func (r *runningTaskIndex) RequeueImmediate(entry *runningEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.byID[entry.id] != entry {
		return
	}
	r.detachLocked(entry)
	entry.inFlightCheck = false
	entry.nextCheck = time.Time{}
	imm, _ := r.queuesFor(entry)
	imm.pushBack(entry)
}

// Reschedule returns an in-flight entry after a poll left it InProgress.
// When pollInterval <= 0, it enters the immediate FIFO tail; otherwise it is
// inserted into the cooldown min-heap at nextCheck = now + pollInterval in
// O(log N) exact order.
func (r *runningTaskIndex) Reschedule(entry *runningEntry, now time.Time, pollInterval time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.byID[entry.id] != entry {
		return
	}
	r.detachLocked(entry)
	entry.inFlightCheck = false

	imm, cool := r.queuesFor(entry)
	if pollInterval <= 0 {
		entry.nextCheck = time.Time{}
		imm.pushBack(entry)
		return
	}

	entry.nextCheck = now.Add(pollInterval)
	heap.Push(cool, entry)
}
