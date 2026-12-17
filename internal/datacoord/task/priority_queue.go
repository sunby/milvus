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

	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

// PriorityQueue is the policy of scheduler.
type PriorityQueue interface {
	Push(task Task)
	// Pop get the task next ready to run.
	Pop() Task
	PopNonIndex() Task
	Counts() (total, indexes int)
	IndexCandidates() []int64
	Get(taskID int64) Task
	Remove(taskID int64)
	TaskCount() int
	TaskCountBy(filter func(Task) bool) int
	TaskCountByType(taskType taskcommon.Type) int
	// RangeFrom visits up to budget queued tasks starting at cursor without
	// copying the queue, returning the next cursor (wrapping to 0 at the end).
	// Callers must not acquire external locks, invoke Task RPC/meta callbacks,
	// or mutate the queue from fn.
	RangeFrom(cursor int, budget int, fn func(Task) bool) int
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// Merge the heads by task ID normally. When index dispatch is capped,
// the other heap remains accessible regardless of the index backlog.
// Heap indices and per-type counts are maintained under lock (a strict leaf lock;
// callers of TaskCountBy and RangeFrom must not acquire external locks or invoke RPC callbacks).
type priorityQueuePolicy struct {
	lock           sync.RWMutex
	tasks          map[int64]Task
	countsByType   map[taskcommon.Type]int
	indexes, other taskHeap
	indexCursor    int
}

type pqItem struct {
	id       int64
	taskType taskcommon.Type
	task     Task
}

// taskHeap implements a min-heap for Task objects, sorted by taskID,
// maintaining an O(1) index map from taskID to heap slice position.
type taskHeap struct {
	items []pqItem
	index map[int64]int
}

func (h *taskHeap) Len() int           { return len(h.items) }
func (h *taskHeap) Less(i, j int) bool { return h.items[i].id < h.items[j].id }

func (h *taskHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.index[h.items[i].id] = i
	h.index[h.items[j].id] = j
}

func (h *taskHeap) Push(x any) {
	item := x.(pqItem)
	h.index[item.id] = len(h.items)
	h.items = append(h.items, item)
}

func (h *taskHeap) Pop() any {
	old := h.items
	n := len(old)
	item := old[n-1]
	old[n-1] = pqItem{}
	h.items = old[:n-1]
	delete(h.index, item.id)
	return item
}

// NewPriorityQueuePolicy creates a new priority queue policy.
func NewPriorityQueuePolicy() *priorityQueuePolicy {
	return &priorityQueuePolicy{
		tasks:        make(map[int64]Task),
		countsByType: make(map[taskcommon.Type]int),
		indexes:      taskHeap{index: make(map[int64]int)},
		other:        taskHeap{index: make(map[int64]int)},
	}
}

func (pqp *priorityQueuePolicy) decrementTypeCount(taskType taskcommon.Type) {
	if c := pqp.countsByType[taskType] - 1; c <= 0 {
		delete(pqp.countsByType, taskType)
	} else {
		pqp.countsByType[taskType] = c
	}
}

func (pqp *priorityQueuePolicy) Push(task Task) {
	taskID := task.GetTaskID()
	taskType := task.GetTaskType()

	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if _, exists := pqp.tasks[taskID]; !exists {
		pqp.tasks[taskID] = task
		pqp.countsByType[taskType]++
		h := &pqp.other
		if taskType == taskcommon.Index {
			h = &pqp.indexes
		}
		heap.Push(h, pqItem{
			id:       taskID,
			taskType: taskType,
			task:     task,
		})
	}
}

func (pqp *priorityQueuePolicy) Pop() Task {
	return pqp.pop(false)
}

func (pqp *priorityQueuePolicy) PopNonIndex() Task {
	return pqp.pop(true)
}

func (pqp *priorityQueuePolicy) pop(nonIndexOnly bool) Task {
	pqp.lock.Lock()
	h := &pqp.other
	if !nonIndexOnly && pqp.indexes.Len() > 0 && (h.Len() == 0 || pqp.indexes.items[0].id < h.items[0].id) {
		h = &pqp.indexes
	}
	if h.Len() == 0 {
		pqp.lock.Unlock()
		return nil
	}

	item := heap.Pop(h).(pqItem)
	delete(pqp.tasks, item.id)
	pqp.decrementTypeCount(item.taskType)
	pqp.lock.Unlock()

	// Preserve the single GetTaskID read on Pop outside the leaf queue lock.
	_ = item.task.GetTaskID()
	return item.task
}

func (pqp *priorityQueuePolicy) Get(taskID int64) Task {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return pqp.tasks[taskID]
}

func (pqp *priorityQueuePolicy) TaskCount() int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return len(pqp.tasks)
}

func (pqp *priorityQueuePolicy) TaskCountBy(filter func(Task) bool) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	count := 0
	for _, task := range pqp.tasks {
		if filter(task) {
			count++
		}
	}
	return count
}

func (pqp *priorityQueuePolicy) TaskCountByType(taskType taskcommon.Type) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return pqp.countsByType[taskType]
}

func (pqp *priorityQueuePolicy) RangeFrom(cursor int, budget int, fn func(Task) bool) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	n := len(pqp.tasks)
	if n == 0 || budget <= 0 {
		return 0
	}
	if cursor < 0 || cursor >= n {
		cursor = 0
	}
	end := cursor + budget
	if end > n {
		end = n
	}
	for i := cursor; i < end; i++ {
		var task Task
		if i < pqp.indexes.Len() {
			task = pqp.indexes.items[i].task
		} else {
			task = pqp.other.items[i-pqp.indexes.Len()].task
		}
		if !fn(task) {
			if i+1 >= n {
				return 0
			}
			return i + 1
		}
	}
	if end >= n {
		return 0
	}
	return end
}

func (pqp *priorityQueuePolicy) TaskIDs() []int64 {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	taskIDs := make([]int64, 0, len(pqp.tasks))
	for _, h := range []*taskHeap{&pqp.indexes, &pqp.other} {
		for _, item := range h.items {
			taskIDs = append(taskIDs, item.id)
		}
	}
	return taskIDs
}

func (pqp *priorityQueuePolicy) Counts() (total, indexes int) {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()
	return len(pqp.tasks), pqp.indexes.Len()
}

// IndexCandidates rotates through a bounded window for coordinator-only
// completions without copying or repricing the entire capped backlog.
func (pqp *priorityQueuePolicy) IndexCandidates() []int64 {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()
	const batchSize = 128
	if pqp.indexCursor >= pqp.indexes.Len() {
		pqp.indexCursor = 0
	}
	start := pqp.indexCursor
	pqp.indexCursor = min(start+batchSize, pqp.indexes.Len())
	ids := make([]int64, 0, pqp.indexCursor-start)
	for _, item := range pqp.indexes.items[start:pqp.indexCursor] {
		ids = append(ids, item.id)
	}
	return ids
}

func (pqp *priorityQueuePolicy) Remove(taskID int64) {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	h := &pqp.indexes
	idx, exists := h.index[taskID]
	if !exists {
		h = &pqp.other
		idx, exists = h.index[taskID]
		if !exists {
			return
		}
	}

	item := heap.Remove(h, idx).(pqItem)
	delete(pqp.tasks, taskID)
	pqp.decrementTypeCount(item.taskType)
}
