package exporter

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/store"
)

const (
	orderedEdgeBatchSize     = 16384
	orderedEdgeSortByteLimit = 4 << 20
	canonicalEdgeKeyOverhead = 48
)

type canonicalEdgeKey struct {
	sourceID uint64
	targetID uint64
	edgeType string
	edgeID   uint64
}

func canonicalEdgeKeyOf(edge *store.EdgeRecord) canonicalEdgeKey {
	return canonicalEdgeKey{
		sourceID: edge.SourceID,
		targetID: edge.TargetID,
		edgeType: edge.Type,
		edgeID:   edge.ID,
	}
}

func compareCanonicalEdgeKeys(left, right canonicalEdgeKey) int {
	switch {
	case left.sourceID < right.sourceID:
		return -1
	case left.sourceID > right.sourceID:
		return 1
	case left.targetID < right.targetID:
		return -1
	case left.targetID > right.targetID:
		return 1
	case left.edgeType < right.edgeType:
		return -1
	case left.edgeType > right.edgeType:
		return 1
	case left.edgeID < right.edgeID:
		return -1
	case left.edgeID > right.edgeID:
		return 1
	default:
		return 0
	}
}

type orderedEdgeMaxHeap []canonicalEdgeKey

func (h orderedEdgeMaxHeap) Len() int { return len(h) }
func (h orderedEdgeMaxHeap) Less(i, j int) bool {
	return compareCanonicalEdgeKeys(h[i], h[j]) > 0
}
func (h orderedEdgeMaxHeap) Swap(i, j int)   { h[i], h[j] = h[j], h[i] }
func (h *orderedEdgeMaxHeap) Push(value any) { *h = append(*h, value.(canonicalEdgeKey)) }
func (h *orderedEdgeMaxHeap) Pop() any {
	old := *h
	value := old[len(old)-1]
	*h = old[:len(old)-1]
	return value
}

// ponytail: rescanning edges in 16384-entry batches bounds sorting storage;
// O(E*ceil(E/16384)) candidate scans trade throughput for memory. Add a
// canonical index if export throughput makes this ceiling material.
func forEachCanonicalEdge(ctx context.Context, graph *store.GraphState, visit func(*store.EdgeRecord) error) error {
	// Use one comparator for resident and page-backed graphs. The edge-type
	// index is useful for filtering, but its length-prefixed keys do not express
	// the documented source/target/type export order across different types.
	var expectedEdges, visited uint64
	var maxTypeBytes int
	if graph.PageBase != nil {
		var err error
		expectedEdges, err = graph.EdgeCountContext(ctx)
		if err != nil {
			return err
		}
	}
	if err := graph.VisitEdges(ctx, func(edge *store.EdgeRecord) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if visited == ^uint64(0) {
			return errors.New("canonical edge count overflow")
		}
		visited++
		maxTypeBytes = max(maxTypeBytes, len(edge.Type))
		return nil
	}); err != nil {
		return err
	}
	if graph.PageBase != nil && visited != expectedEdges {
		return fmt.Errorf("page edge catalog disagrees with scan: visited %d, expected %d", visited, expectedEdges)
	}
	batchSize := orderedEdgeBatchSize
	if maxTypeBytes >= orderedEdgeSortByteLimit-canonicalEdgeKeyOverhead {
		batchSize = 1
	} else if retained := canonicalEdgeKeyOverhead + maxTypeBytes; retained > 0 {
		batchSize = min(batchSize, orderedEdgeSortByteLimit/retained)
	}
	selected := make(orderedEdgeMaxHeap, 0, batchSize)
	var last canonicalEdgeKey
	haveLast := false
	for {
		selected = selected[:0]
		err := graph.VisitEdges(ctx, func(edge *store.EdgeRecord) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := canonicalEdgeKeyOf(edge)
			if haveLast && compareCanonicalEdgeKeys(key, last) <= 0 {
				return nil
			}
			if len(selected) < batchSize {
				selected = append(selected, key)
				if len(selected) == batchSize {
					heap.Init(&selected)
				}
				return nil
			}
			if compareCanonicalEdgeKeys(key, selected[0]) < 0 {
				selected[0] = key
				heap.Fix(&selected, 0)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return nil
		}
		slices.SortFunc(selected, compareCanonicalEdgeKeys)
		for _, key := range selected {
			if err := visitCanonicalEdgeByKey(ctx, graph, key, visit); err != nil {
				return err
			}
			last = key
			haveLast = true
		}
	}
}

func visitCanonicalEdgeByKey(ctx context.Context, graph *store.GraphState, key canonicalEdgeKey, visit func(*store.EdgeRecord) error) error {
	return graph.VisitEdge(ctx, key.edgeID, func(edge *store.EdgeRecord) error {
		if edge == nil {
			return fmt.Errorf("canonical edge %d is missing from the snapshot", key.edgeID)
		}
		if canonicalEdgeKeyOf(edge) != key {
			return fmt.Errorf("canonical edge %d changed during export", key.edgeID)
		}
		return visit(edge)
	})
}
