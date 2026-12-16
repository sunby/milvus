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

package compaction

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCompactionTriggerDirtyAndFullFallback(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
		pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}

	// Register 5 collections: coll 1..4 normal, coll 5 has collection TTL.
	for collID := int64(1); collID <= 5; collID++ {
		var props []*commonpb.KeyValuePair
		if collID == 5 {
			props = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
		}
		store.PutCollection(&meta.CollectionInfo{
			ID:         collID,
			Schema:     &schemapb.CollectionSchema{Name: "c"},
			Properties: props,
		})
		segs.SetSegment(collID*10+1, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            collID*10 + 1,
			CollectionID:  collID,
			PartitionID:   collID * 100,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			NumOfRows:     100,
		}))
	}

	var mu sync.Mutex
	visited := make([]int64, 0)
	resetVisited := func() {
		mu.Lock()
		visited = visited[:0]
		mu.Unlock()
	}
	getVisited := func() []int64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]int64(nil), visited...)
	}

	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		mu.Lock()
		visited = append(visited, collID)
		mu.Unlock()
		coll := mt.GetCollection(collID)
		return coll, nil
	})
	im := &index.IndexMeta{
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	_, alloc := newIncrementingRootCoordAllocator(t)
	tr := NewCompactionTrigger(mt, im, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())
	tr.fallbackMinBatch = 2 // force small batches for deterministic multi-tick testing

	// 1. fullFallback.enabled=false: only TTL collection (5) is inspected when clean.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 2. Marking collection 2 dirty via segment publish wakes it on next global tick.
	segs.SetSegment(22, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            22,
		CollectionID:  2,
		PartitionID:   200,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     100,
	}))
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{2, 5}, getVisited())

	// Next global tick without new changes inspects only TTL collection (5).
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 3. Manual / single-collection signal (collectionID > 0) always bypasses dirty filter.
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(3).WithIsForce(true)))
	assert.ElementsMatch(t, []int64{3}, getVisited())

	// 4. Segment SetIsCompacting(..., false) marks collection dirty.
	segs.SetIsCompacting(41, true)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())
	segs.SetIsCompacting(41, false)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{4, 5}, getVisited())

	// 5. Dynamic config change triggers one full pass over all collections even with fullFallback=false.
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "2048")
	seenAcrossConfigPass := typeutil.NewUniqueSet()
	for i := 0; i < 3; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		seenAcrossConfigPass.Insert(getVisited()...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, seenAcrossConfigPass.Collect())
	// Once config refresh pass completes, returns to TTL-only (5).
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 6. fullFallback.enabled=true: cursor smoothly covers all 5 collections across 3 ticks (batch size 2).
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	seenFallback := typeutil.NewUniqueSet()
	batchSizes := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		v := getVisited()
		batchSizes = append(batchSizes, len(v))
		seenFallback.Insert(v...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, seenFallback.Collect())
	// Each tick only scanned a bounded subset (2 fallback + TTL coll 5 deduplicated), never all 5 at once.
	for _, sz := range batchSizes {
		assert.LessOrEqual(t, sz, 3)
	}
}

func TestCompactionTriggerSkipsAutoCompactionDisabledBeforeIndexFilter(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	store.PutCollection(&meta.CollectionInfo{
		ID:     1,
		Schema: &schemapb.CollectionSchema{Name: "disabled_coll"},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAutoCompactionKey, Value: "false"},
		},
	})
	segs.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            10,
		CollectionID:  1,
		PartitionID:   100,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
	}))

	getCollCalls := 0
	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		getCollCalls++
		return mt.GetCollection(collID), nil
	})
	_, alloc := newIncrementingRootCoordAllocator(t)
	tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())

	// If FilterInIndexedSegments ran before IsCollectionAutoCompactionEnabled, it would panic on nil indexMeta
	// or call handler.GetCollection twice. Now it checks auto compaction first and returns cleanly with 1 call.
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, 1, getCollCalls)
}
