package engine

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/search"
	"github.com/mrchypark/latticedb-go/internal/store"
)

// searchVectorGraph searches an already namespace-selected graph. The caller
// owns option namespace resolution and budget construction.
func searchVectorGraph(graph *store.GraphState, vector []float32, opts VectorSearchOptions, budget *directSearchBudget, disableIndex bool) ([]VectorSearchResult, bool, error) {
	if graph == nil {
		return nil, false, errors.New("vector search requires a graph")
	}
	if budget == nil {
		return nil, false, errors.New("vector search requires a budget")
	}
	if graph.VectorDimensions > 0 && len(vector) != int(graph.VectorDimensions) {
		return nil, false, fmt.Errorf("vector length %d does not match configured dimensions %d", len(vector), graph.VectorDimensions)
	}
	for _, value := range vector {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, false, errors.New("vector contains non-finite value")
		}
	}

	limit := uint64(opts.K)
	if limit == 0 {
		limit = 10
	}
	metric := opts.Metric
	if metric == 0 && graph.VectorNamespace != nil {
		metric = graph.VectorNamespace.Metric
	}
	if metric != VectorMetricL2 && metric != VectorMetricCosine && metric != VectorMetricDotProduct {
		return nil, false, fmt.Errorf("%w: vector metric %d is unsupported", ErrUnsupportedOption, metric)
	}

	var allowedSet map[uint64]struct{}
	if len(opts.AllowedNodeIDs) > 0 {
		allowedSet = make(map[uint64]struct{}, len(opts.AllowedNodeIDs))
		for _, id := range opts.AllowedNodeIDs {
			allowedSet[id] = struct{}{}
		}
	}
	hasFilter := allowedSet != nil || opts.Filter != nil
	matchesFilter := func(id uint64) bool {
		if allowedSet != nil {
			if _, ok := allowedSet[id]; !ok {
				return false
			}
		}
		if opts.Filter != nil && !opts.Filter(id) {
			return false
		}
		return true
	}

	queryVector := vector
	capacity := limit

	// Fast path: caller provided an explicit AllowedNodeIDs pre-filter set.
	// Evaluate only those candidate IDs directly instead of scanning the full graph.
	if allowedSet != nil && (opts.Exact || metric != VectorMetricL2 || uint64(len(allowedSet)) <= max(uint64(64), limit*4)) {
		return searchVectorAllowedExact(graph, queryVector, metric, opts.AllowedNodeIDs, matchesFilter, capacity, budget)
	}

	// HNSW approximate path (currently L2-indexed; adaptive filtered HNSW when filtered).
	if metric == VectorMetricL2 && graph.PageBase != nil && graph.Nodes.Len() == 0 && graph.DeletedNodes.Len() == 0 && !opts.Exact && !disableIndex {
		if !graph.PageBase.SearchIndexesCurrent {
			return nil, false, ErrVectorIndexMaintenanceRequired
		}
		pageIndex := store.PageVectorIndex{Tx: graph.PageBase.Tx, Namespace: pageVectorNamespaceKey(graph.VectorNamespace)}
		meta, hasIndex, err := pageIndex.MetaWithPresence()
		if err != nil {
			return nil, false, err
		}
		if !hasIndex {
			return nil, false, fmt.Errorf("%w: page HNSW index is missing", ErrVectorIndexMaintenanceRequired)
		}
		ef := int(opts.EfSearch)
		if ef == 0 {
			ef = vectorIndexSearchEF
		}
		searchK := int(limit)
		if hasFilter {
			ef = min(max(ef*4, searchK*4), 512)
			searchK = ef
		}
		ef = max(ef, searchK)
		genCache, _ := graph.PageVectorNodeCache.(*pageVectorGenCache)
		pageResults, err := pageVectorSearchWithMetaCached(budget.ctx, pageIndex, queryVector, searchK, ef, configuredVectorIndexM(graph), budget, meta, genCache)
		if err != nil {
			return nil, false, err
		}
		if hasFilter {
			filtered := make([]VectorSearchResult, 0, min(int(limit), len(pageResults)))
			for _, r := range pageResults {
				if matchesFilter(r.NodeID) {
					filtered = append(filtered, r)
					if uint64(len(filtered)) >= limit {
						return filtered, false, nil
					}
				}
			}
		} else if uint64(len(pageResults)) >= min(limit, meta.Count-meta.DeletedCount) {
			return pageResults, false, nil
		}
	}
	exactFallbackUsed := graph.PageBase != nil && !opts.Exact && !disableIndex && metric == VectorMetricL2
	if metric == VectorMetricL2 && graph.PageBase == nil && !opts.Exact && !disableIndex && graph.VectorIndex.Nodes.Len() > 0 {
		capacity = min(limit, graph.VectorLiveCount)
	}
	results := make([]VectorSearchResult, 0, int(capacity))
	if metric == VectorMetricL2 && graph.PageBase == nil && !opts.Exact && !disableIndex && graph.VectorIndex.Nodes.Len() > 0 {
		entry := graph.VectorIndex.EntryID
		for level := graph.VectorIndex.MaxLevel; level > 0; level-- {
			var err error
			entry, err = vectorGreedyBudget(graph, queryVector, entry, level, budget)
			if err != nil {
				return nil, false, err
			}
		}
		ef := int(opts.EfSearch)
		if ef == 0 {
			ef = vectorIndexSearchEF
		}
		if hasFilter {
			ef = min(max(ef*4, int(capacity)*4), 512)
		}
		ef = max(ef, int(capacity))
		maxVisited := uint64(graph.VectorIndex.Nodes.Len())
		if byWork := budget.maxWork/uint64(max(1, len(queryVector))) + 1; maxVisited > byWork {
			maxVisited = byWork
		}
		// Visited entries are charged as they are discovered so small-Ef searches are
		// not rejected solely because the index is large.
		scratchBytes := saturatingAdd(256, saturatingMul(uint64(ef), 32))
		if err := budget.reserveBytes(scratchBytes); err != nil {
			return nil, false, err
		}
		budget.annVisitedLimit = (budget.maxBytes - budget.bytes) / 80
		if budget.annVisitedLimit == 0 {
			return nil, false, fmt.Errorf("%w: search memory exceeds budget", ErrResourceLimit)
		}
		annBytesBefore := budget.bytes
		scratch := acquireVectorSearchScratch(int(maxVisited), int(maxVisited), ef*2)
		candidates, searchErr := vectorSearchLayerBudget(graph, queryVector, entry, 0, ef, 0, scratch, budget)
		if searchErr != nil {
			releaseVectorSearchScratch(scratch)
			return nil, false, searchErr
		}
		budget.bytes += uint64(len(scratch.visited)) * 80
		for _, candidate := range candidates {
			if hasFilter && !matchesFilter(candidate.id) {
				continue
			}
			results = pushVectorResult(results, VectorSearchResult{NodeID: candidate.id, Distance: float32(math.Sqrt(candidate.distance))}, int(capacity))
		}
		releaseVectorSearchScratch(scratch)
		if len(results) == int(capacity) {
			if err := budget.check(); err != nil {
				return nil, false, err
			}
			slices.SortFunc(results, compareVectorResult)
			return results, false, nil
		}
		budget.releaseBytes(budget.bytes - annBytesBefore + scratchBytes)
		// Disconnected or degenerate ANN graphs fall back to exact search to honor K.
		exactFallbackUsed = true
		results = results[:0]
	}
	if err := budget.reserveBytes(capacity * 16); err != nil {
		return nil, false, err
	}
	defer budget.releaseBytes(capacity * 16)
	var stack [64]vectorCandidate
	candidateStorage := stack[:0]
	if capacity > uint64(len(stack)) {
		candidateStorage = make([]vectorCandidate, 0, int(capacity))
	}
	exact := vectorCandidateHeap{items: candidateStorage, max: true, exact: metric == VectorMetricL2}
	cutoff := math.Inf(1)
	cmpCandidate := compareExactVectorCandidate
	if metric != VectorMetricL2 {
		cmpCandidate = compareVectorCandidate
	}
	if err := graph.VisitNodes(store.WithPageReadBudget(budget.ctx, budget), func(node *store.NodeRecord) error {
		if hasFilter && !matchesFilter(node.ID) {
			return budget.add(1)
		}
		vectorValue, ok := selectedVector(graph, node)
		if !ok {
			return budget.add(1)
		}
		if err := budget.add(uint64(len(queryVector))); err != nil {
			return err
		}
		var distance float64
		var err error
		if metric == VectorMetricL2 {
			if len(queryVector) < 256 {
				distance, err = search.SquaredVectorDistance(vectorValue, queryVector)
			} else {
				distance, err = search.SquaredVectorDistanceContext(budget.ctx, vectorValue, queryVector)
			}
		} else {
			distance, err = search.MetricDistance(budget.ctx, uint8(metric), vectorValue, queryVector)
		}
		if err != nil {
			return err
		}
		if distance > cutoff || capacity == 0 {
			return nil
		}
		candidate := vectorCandidate{id: node.ID, distance: distance}
		if len(exact.items) == int(capacity) {
			if cmpCandidate(candidate, exact.items[0]) >= 0 {
				return nil
			}
			exact.pop()
		}
		exact.items = pushVectorCandidateHeap(exact, candidate)
		if len(exact.items) == int(capacity) {
			if metric == VectorMetricL2 {
				cutoff = exact.items[0].distance * (1 + exactSquaredRoundingMargin)
				// With nonzero squared sums >= 2^-298, a subnormal L2 bin
				// spans less than a factor of four in squared distance.
				if exact.items[0].distance < smallestNormalL2Squared {
					cutoff = exact.items[0].distance * 4
				}
			} else {
				cutoff = exact.items[0].distance
			}
		}
		return nil
	}); err != nil {
		return nil, false, pageStorageOpenError(err)
	}
	if err := budget.check(); err != nil {
		return nil, false, err
	}
	slices.SortFunc(exact.items, cmpCandidate)
	for _, candidate := range exact.items {
		dist := candidate.distance
		if metric == VectorMetricL2 {
			dist = math.Sqrt(dist)
		}
		results = append(results, VectorSearchResult{NodeID: candidate.id, Distance: float32(dist)})
	}
	return results, exactFallbackUsed, nil
}

func searchVectorAllowedExact(
	graph *store.GraphState,
	queryVector []float32,
	metric VectorMetric,
	allowedIDs []uint64,
	matchesFilter func(uint64) bool,
	capacity uint64,
	budget *directSearchBudget,
) ([]VectorSearchResult, bool, error) {
	if capacity == 0 {
		return nil, false, nil
	}
	if err := budget.reserveBytes(capacity * 16); err != nil {
		return nil, false, err
	}
	defer budget.releaseBytes(capacity * 16)
	seen := make(map[uint64]struct{}, len(allowedIDs))
	exact := vectorCandidateHeap{items: make([]vectorCandidate, 0, int(min(capacity, uint64(len(allowedIDs))))), max: true, exact: metric == VectorMetricL2}
	cmpCandidate := compareExactVectorCandidate
	if metric != VectorMetricL2 {
		cmpCandidate = compareVectorCandidate
	}
	ctx := store.WithPageReadBudget(budget.ctx, budget)
	for _, id := range allowedIDs {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if !matchesFilter(id) {
			continue
		}
		if err := budget.check(); err != nil {
			return nil, false, err
		}
		var node *store.NodeRecord
		var err error
		if graph.PageBase != nil {
			if graph.DeletedNodes.Get(id) {
				continue
			}
			if overlay := graph.Nodes.Get(id); overlay != nil {
				node = overlay
			} else {
				err = graph.PageBase.VisitNode(ctx, id, func(r *store.NodeRecord) error {
					node = r
					return nil
				})
				if err != nil {
					return nil, false, pageStorageOpenError(err)
				}
			}
		} else {
			node, err = graph.ReadNode(id)
			if err != nil {
				return nil, false, err
			}
		}
		if node == nil {
			continue
		}
		vectorValue, ok := selectedVector(graph, node)
		if !ok {
			if err := budget.add(1); err != nil {
				return nil, false, err
			}
			continue
		}
		if err := budget.add(uint64(len(queryVector))); err != nil {
			return nil, false, err
		}
		var dist float64
		if metric == VectorMetricL2 {
			dist, err = search.SquaredVectorDistance(vectorValue, queryVector)
		} else {
			dist, err = search.MetricDistance(budget.ctx, uint8(metric), vectorValue, queryVector)
		}
		if err != nil {
			return nil, false, err
		}
		candidate := vectorCandidate{id: node.ID, distance: dist}
		if len(exact.items) == int(capacity) {
			if cmpCandidate(candidate, exact.items[0]) >= 0 {
				continue
			}
			exact.pop()
		}
		exact.items = pushVectorCandidateHeap(exact, candidate)
	}
	slices.SortFunc(exact.items, cmpCandidate)
	results := make([]VectorSearchResult, len(exact.items))
	for i, candidate := range exact.items {
		dist := candidate.distance
		if metric == VectorMetricL2 {
			dist = math.Sqrt(dist)
		}
		results[i] = VectorSearchResult{NodeID: candidate.id, Distance: float32(dist)}
	}
	return results, false, nil
}
