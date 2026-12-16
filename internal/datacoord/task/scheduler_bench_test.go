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
	"fmt"
	"testing"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

type benchCluster struct {
	session.Cluster
	slots map[int64]*session.WorkerSlots
}

func (c *benchCluster) QuerySlot() map[int64]*session.WorkerSlots {
	return c.slots
}

type benchTask struct {
	id        int64
	taskType  taskcommon.Type
	state     taskcommon.State
	queueTime time.Time
	startTime time.Time
	endTime   time.Time
}

func (t *benchTask) GetTaskID() int64               { return t.id }
func (t *benchTask) GetTaskType() taskcommon.Type   { return t.taskType }
func (t *benchTask) GetTaskState() taskcommon.State { return t.state }
func (t *benchTask) GetTaskSlot() int64             { return 1 }
func (t *benchTask) GetTaskResource() taskcommon.Resource {
	return taskcommon.Resource{CPU: 1, Memory: 1 << 30}
}

func (t *benchTask) SetTaskTime(timeType taskcommon.TimeType, tm time.Time) {
	switch timeType {
	case taskcommon.TimeQueue:
		t.queueTime = tm
	case taskcommon.TimeStart:
		t.startTime = tm
	case taskcommon.TimeEnd:
		t.endTime = tm
	}
}

func (t *benchTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	switch timeType {
	case taskcommon.TimeQueue:
		return t.queueTime
	case taskcommon.TimeStart:
		return t.startTime
	case taskcommon.TimeEnd:
		return t.endTime
	default:
		return time.Time{}
	}
}

func (t *benchTask) GetTaskVersion() int64                                          { return 1 }
func (t *benchTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {}
func (t *benchTask) QueryTaskOnWorker(session.Cluster)                              {}
func (t *benchTask) DropTaskOnWorker(session.Cluster)                               {}

// Implement both CoordinatorTask and PublishingTask like indexBuildTask.
func (t *benchTask) CanCompleteOnCoordinator() bool { return false }

func (t *benchTask) CompleteOnCoordinator(context.Context, session.Cluster) CoordinatorResult {
	return LocalNeedsWorker
}

func (t *benchTask) QueryTaskForPublication(session.Cluster) func() { return nil }

func silenceBenchLogs(b *testing.B) {
	b.Helper()
	prev := mlog.GetLevel()
	mlog.SetLevel(mlog.ErrorLevel)
	b.Cleanup(func() {
		mlog.SetLevel(prev)
	})
}

func BenchmarkGlobalScheduler_ScheduleBlockedHead(b *testing.B) {
	silenceBenchLogs(b)
	for _, n := range []int{200_000, 1_000_000} {
		b.Run(fmt.Sprintf("pending=%d", n), func(b *testing.B) {
			cluster := &benchCluster{slots: map[int64]*session.WorkerSlots{}}
			s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			b.Cleanup(s.Stop)

			tasks := make([]benchTask, n)
			for i := 0; i < n; i++ {
				tasks[i] = benchTask{
					id:       int64(i + 1),
					taskType: taskcommon.Index,
					state:    taskcommon.Init,
				}
				s.Enqueue(&tasks[i])
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.schedule()
			}
		})
	}
}

func BenchmarkGlobalScheduler_CheckPublishSlotsFull(b *testing.B) {
	silenceBenchLogs(b)
	for _, n := range []int{200_000, 1_000_000} {
		b.Run(fmt.Sprintf("running=%d", n), func(b *testing.B) {
			cluster := &benchCluster{}
			s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			b.Cleanup(s.Stop)

			// Saturate all publishSlots so avail == 0.
			for i := 0; i < cap(s.publishSlots); i++ {
				s.publishSlots <- struct{}{}
			}
			b.Cleanup(func() {
				for len(s.publishSlots) > 0 {
					<-s.publishSlots
				}
			})

			tasks := make([]benchTask, n)
			for i := 0; i < n; i++ {
				tasks[i] = benchTask{
					id:       int64(i + 1),
					taskType: taskcommon.Index,
					state:    taskcommon.InProgress,
				}
				s.Enqueue(&tasks[i])
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.check()
			}
		})
	}
}

func BenchmarkGlobalScheduler_CheckPublishSlotsPartial(b *testing.B) {
	silenceBenchLogs(b)
	for _, n := range []int{200_000, 1_000_000} {
		b.Run(fmt.Sprintf("running=%d_avail=16", n), func(b *testing.B) {
			cluster := &benchCluster{}
			s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			s.queryPollInterval = 0
			b.Cleanup(s.Stop)

			// Leave 16 publish slots available.
			const avail = 16
			filled := cap(s.publishSlots) - avail
			for i := 0; i < filled; i++ {
				s.publishSlots <- struct{}{}
			}
			b.Cleanup(func() {
				for len(s.publishSlots) > 0 {
					<-s.publishSlots
				}
			})

			tasks := make([]benchTask, n)
			for i := 0; i < n; i++ {
				tasks[i] = benchTask{
					id:       int64(i + 1),
					taskType: taskcommon.Index,
					state:    taskcommon.InProgress,
				}
				s.Enqueue(&tasks[i])
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.check()
			}
		})
	}
}

func BenchmarkGlobalScheduler_UpdateTaskTimeMetrics(b *testing.B) {
	silenceBenchLogs(b)
	for _, half := range []int{100_000, 500_000} {
		b.Run(fmt.Sprintf("total=%d", half*2), func(b *testing.B) {
			cluster := &benchCluster{}
			s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			b.Cleanup(s.Stop)

			tasks := make([]benchTask, half*2)
			for i := 0; i < half; i++ {
				tasks[i] = benchTask{
					id:       int64(i + 1),
					taskType: taskcommon.Index,
					state:    taskcommon.Init,
				}
				s.Enqueue(&tasks[i])
			}
			for i := half; i < half*2; i++ {
				tasks[i] = benchTask{
					id:       int64(i + 1),
					taskType: taskcommon.Index,
					state:    taskcommon.InProgress,
				}
				s.Enqueue(&tasks[i])
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.updateTaskTimeMetrics()
			}
		})
	}
}
