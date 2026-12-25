package engine

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/search"
	"github.com/mrchypark/latticedb-go/internal/store"
)

const maxSearchGraphHops = 8

func vectorSearchGraphMetric(metric VectorMetric) SearchGraphMetric {
	switch metric {
	case VectorMetricCosine:
		return SearchGraphCosine
	case VectorMetricDotProduct:
		return SearchGraphDotProduct
	default:
		return SearchGraphL2
	}
}

func combineAllowedNodeIDs(a, b []uint64) (ids []uint64, emptyIntersection bool) {
	if len(a) == 0 {
		return b, false
	}
	if len(b) == 0 {
		return a, false
	}
	setB := make(map[uint64]struct{}, len(b))
	for _, id := range b {
		setB[id] = struct{}{}
	}
	out := make([]uint64, 0, min(len(a), len(b)))
	for _, id := range a {
		if _, ok := setB[id]; ok {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil, true
	}
	return out, false
}

func combineNodeFilters(a, b func(uint64) bool) func(uint64) bool {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func(id uint64) bool {
		return a(id) && b(id)
	}
}

func (opts SearchGraphOptions) needsHybridEngine() bool {
	if opts.FTS != nil && opts.Vector != nil {
		return true
	}
	if opts.RRFK > 0 || opts.MMRLambda > 0 || opts.AnchorNodeID != 0 {
		return true
	}
	if opts.Expand != nil {
		if opts.Expand.Direction != SearchGraphOutgoing ||
			len(opts.Expand.EdgeTypes) > 0 ||
			opts.Expand.MaxHops > 0 ||
			opts.Expand.MaxPerNodeFanout > 0 ||
			len(opts.Expand.SeedNodeIDs) > 0 ||
			opts.Expand.Boost > 0 {
			return true
		}
	}
	return false
}

func resolveExpansionEdgeTypes(exp SearchGraphExpansion) ([]string, error) {
	var types []string
	if exp.EdgeType != "" {
		if err := store.ValidateEdgeType(exp.EdgeType); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
		types = append(types, exp.EdgeType)
	}
	for _, et := range exp.EdgeTypes {
		if et == "" {
			continue
		}
		if err := store.ValidateEdgeType(et); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
		if !slices.Contains(types, et) {
			types = append(types, et)
		}
	}
	return types, nil
}

func (tx *Tx) searchGraphHybrid(ctx context.Context, opts SearchGraphOptions) (SearchGraphResult, error) {
	if opts.FTS == nil && opts.Vector == nil && (opts.Expand == nil || len(opts.Expand.SeedNodeIDs) == 0) {
		return SearchGraphResult{}, fmt.Errorf("%w: supply at least one search arm (FTS, Vector, or Expand with SeedNodeIDs)", ErrInvalidArgument)
	}
	if opts.MMRLambda < 0 || opts.MMRLambda > 1 {
		return SearchGraphResult{}, fmt.Errorf("%w: MMRLambda must be in (0, 1]", ErrInvalidArgument)
	}
	candidateK := opts.CandidateK
	if candidateK == 0 {
		candidateK = opts.ResultK
	}
	budget, err := newDirectSearchBudget(ctx, opts.MaxWork, opts.MaxBytes, max(candidateK, opts.ResultK))
	if err != nil {
		return SearchGraphResult{}, err
	}
	ctx = store.WithPageReadBudget(budget.ctx, budget)
	remaining := opts.MaxRows
	if remaining == 0 {
		remaining = maxSearchResults
	}
	chargeRows := func(count uint64) error {
		if count > remaining {
			return fmt.Errorf("%w: search graph row budget exceeded", ErrResourceLimit)
		}
		remaining -= count
		return nil
	}

	rrfK := float64(opts.RRFK)
	if rrfK <= 0 {
		rrfK = 60.0
	}

	result := SearchGraphResult{
		DatabaseID: tx.graph.DatabaseID,
		CommitID:   tx.commitID,
		Metric:     SearchGraphRRF,
		Direction:  SearchGraphHigherFirst,
		Exact:      true,
	}

	type fusedEntry struct {
		nodeID          uint64
		seedNodeID      uint64
		edgeID          uint64
		hop             uint8
		convergentPaths uint32
		ftsScore        float32
		vectorScore     float32
		graphScore      float32
		rrfScore        float64
		hasFTS          bool
		hasVector       bool
		hasGraph        bool
	}
	fused := make(map[uint64]*fusedEntry)
	getOrCreate := func(id uint64) *fusedEntry {
		if e, ok := fused[id]; ok {
			return e
		}
		e := &fusedEntry{nodeID: id}
		fused[id] = e
		return e
	}

	armCount := 0
	var primarySeeds []uint64

	// 1. FTS Arm (global or named index)
	if opts.FTS != nil {
		armCount++
		allowedIDs, emptyAllow := combineAllowedNodeIDs(opts.AllowedNodeIDs, opts.FTS.AllowedNodeIDs)
		filter := combineNodeFilters(opts.Filter, opts.FTS.Filter)
		if emptyAllow {
			filter = func(uint64) bool { return false }
		}
		ftsOpts := FTSSearchOptions{
			Limit:          candidateK,
			Scoring:        opts.FTS.Scoring,
			Analyzer:       opts.FTS.Analyzer,
			AllowedNodeIDs: allowedIDs,
			Filter:         filter,
		}
		if err := validateFTSSearchScoring(ftsOpts); err != nil {
			return SearchGraphResult{}, err
		}
		var matches []FTSSearchResult
		if opts.FTS.IndexName != "" {
			named, err := ftsSearchNamedIndexGraph(ctx, tx.graph, opts.FTS.IndexName, opts.FTS.Text, ftsOpts, budget)
			if err != nil {
				return SearchGraphResult{}, pageStorageOpenError(err)
			}
			matches = make([]FTSSearchResult, len(named))
			for i, m := range named {
				matches[i] = FTSSearchResult{NodeID: m.EntityID, Score: m.Score}
			}
		} else {
			matches, err = tx.db.ftsSearchGraph(ctx, tx.graph, opts.FTS.Text, ftsOpts, budget)
			if err != nil {
				return SearchGraphResult{}, pageStorageOpenError(err)
			}
		}
		result.Analyzer = opts.FTS.Analyzer
		if err := chargeRows(uint64(len(matches))); err != nil {
			return SearchGraphResult{}, err
		}
		boost := float64(opts.FTS.Boost)
		if boost <= 0 {
			boost = 1.0
		}
		for rank, m := range matches {
			e := getOrCreate(m.NodeID)
			e.ftsScore = m.Score
			e.hasFTS = true
			// Rank-space RRF boosting: 1 / (k + (rank+1)/d)
			e.rrfScore += 1.0 / (rrfK + float64(rank+1)/boost)
			primarySeeds = append(primarySeeds, m.NodeID)
		}
	}

	// 2. Vector Arm (Exact or HNSW, L2/Cosine/DotProduct)
	var vectorGraph *store.GraphState
	if opts.Vector != nil {
		armCount++
		if !tx.db.enableVector || tx.graph.VectorDimensions == 0 {
			return SearchGraphResult{}, fmt.Errorf("%w: vector search is disabled", ErrUnsupportedOption)
		}
		result.Namespace, err = resolveVectorNamespace(tx.graph, opts.Vector.Namespace)
		if err != nil {
			return SearchGraphResult{}, err
		}
		graph := tx.graph
		if result.Namespace != nil {
			graph = vectorNamespaceFacade(graph, *result.Namespace)
		}
		vectorGraph = graph
		if err := budget.add(uint64(len(opts.Vector.Embedding))); err != nil {
			return SearchGraphResult{}, err
		}
		allowedIDs, emptyAllow := combineAllowedNodeIDs(opts.AllowedNodeIDs, opts.Vector.AllowedNodeIDs)
		filter := combineNodeFilters(opts.Filter, opts.Vector.Filter)
		if emptyAllow {
			filter = func(uint64) bool { return false }
		}
		matches, fallback, err := searchVectorGraph(graph, opts.Vector.Embedding, VectorSearchOptions{
			K:              candidateK,
			Exact:          !opts.Vector.Approximate,
			EfSearch:       opts.Vector.EfSearch,
			Metric:         opts.Vector.Metric,
			AllowedNodeIDs: allowedIDs,
			Filter:         filter,
		}, budget, tx.db.disableVectorIndex)
		if err != nil {
			return SearchGraphResult{}, pageStorageOpenError(err)
		}
		if fallback {
			tx.db.vectorExactFallbacks.Add(1)
		}
		if opts.Vector.Approximate && !tx.db.disableVectorIndex && !fallback && (graph.PageBase != nil || graph.VectorIndex.Nodes.Len() > 0) {
			result.Exact = false
		}
		if err := chargeRows(uint64(len(matches))); err != nil {
			return SearchGraphResult{}, err
		}
		boost := float64(opts.Vector.Boost)
		if boost <= 0 {
			boost = 1.0
		}
		for rank, m := range matches {
			e := getOrCreate(m.NodeID)
			e.vectorScore = m.Distance
			e.hasVector = true
			e.rrfScore += 1.0 / (rrfK + float64(rank+1)/boost)
			primarySeeds = append(primarySeeds, m.NodeID)
		}
	}

	// 3. Bounded Multi-Hop, Bidirectional, Hub-Capped Graph Expansion Arm (#286)
	if opts.Expand != nil {
		exp := *opts.Expand
		edgeTypes, err := resolveExpansionEdgeTypes(exp)
		if err != nil {
			return SearchGraphResult{}, err
		}
		if exp.TargetLabel != "" {
			if err := store.ValidateCreateLabels([]string{exp.TargetLabel}); err != nil {
				return SearchGraphResult{}, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
			}
		}
		maxHops := exp.MaxHops
		if maxHops == 0 {
			maxHops = 1
		}
		if maxHops > maxSearchGraphHops {
			return SearchGraphResult{}, fmt.Errorf("%w: MaxHops %d exceeds limit %d", ErrInvalidArgument, maxHops, maxSearchGraphHops)
		}
		seeds := exp.SeedNodeIDs
		if len(seeds) == 0 {
			seeds = primarySeeds
		}
		// Deduplicate seeds while preserving deterministic order.
		seenSeeds := make(map[uint64]struct{}, len(seeds))
		uniqueSeeds := make([]uint64, 0, len(seeds))
		for _, id := range seeds {
			if _, dup := seenSeeds[id]; !dup {
				seenSeeds[id] = struct{}{}
				uniqueSeeds = append(uniqueSeeds, id)
			}
		}

		type expandedHit struct {
			targetID        uint64
			firstSeedID     uint64
			firstEdgeID     uint64
			minHop          uint8
			convergentPaths uint32
			score           float64
		}
		hits := make(map[uint64]*expandedHit)
		allowedFilter := combineNodeFilters(
			func(id uint64) bool {
				if len(opts.AllowedNodeIDs) == 0 {
					return true
				}
				return slices.Contains(opts.AllowedNodeIDs, id)
			},
			opts.Filter,
		)

		for _, seedID := range uniqueSeeds {
			type frontierItem struct {
				nodeID uint64
				hop    uint8
			}
			visited := map[uint64]struct{}{seedID: {}}
			queue := []frontierItem{{nodeID: seedID, hop: 0}}
			for len(queue) > 0 {
				cur := queue[0]
				queue = queue[1:]
				if cur.hop >= maxHops {
					continue
				}
				nextHop := cur.hop + 1
				var fanout uint32
				visitNeighbor := func(edgeID, neighborID uint64, edgeType string) error {
					if exp.MaxPerNodeFanout > 0 && fanout >= exp.MaxPerNodeFanout {
						return io.EOF
					}
					if len(edgeTypes) > 0 && !slices.Contains(edgeTypes, edgeType) {
						return nil
					}
					if err := chargeRows(1); err != nil {
						return err
					}
					if err := budget.add(1); err != nil {
						return err
					}
					fanout++
					if _, seen := visited[neighborID]; seen {
						if exp.MaxPerNodeFanout > 0 && fanout >= exp.MaxPerNodeFanout {
							return io.EOF
						}
						return nil
					}
					visited[neighborID] = struct{}{}
					labelMatch := true
					if exp.TargetLabel != "" {
						target, lease, err := tx.graph.ReadNodeOwned(ctx, neighborID)
						if err != nil {
							if lease != nil {
								lease.Release()
							}
							return err
						}
						if target != nil {
							labelMatch = slices.Contains(target.Labels, exp.TargetLabel)
						} else {
							labelMatch = false
						}
						if lease != nil {
							lease.Release()
						}
					}
					if labelMatch && allowedFilter(neighborID) {
						hit := hits[neighborID]
						if hit == nil {
							hit = &expandedHit{
								targetID:    neighborID,
								firstSeedID: seedID,
								firstEdgeID: edgeID,
								minHop:      nextHop,
							}
							hits[neighborID] = hit
						} else if nextHop < hit.minHop {
							hit.minHop = nextHop
							hit.firstEdgeID = edgeID
						}
						hit.convergentPaths++
						// Saturating convergent activation decayed by hop distance
						hit.score += 1.0 / float64(nextHop)
					}
					if nextHop < maxHops {
						queue = append(queue, frontierItem{nodeID: neighborID, hop: nextHop})
					}
					if exp.MaxPerNodeFanout > 0 && fanout >= exp.MaxPerNodeFanout {
						return io.EOF
					}
					return nil
				}

				if err := visitSearchGraphAdjacency(ctx, tx.graph, cur.nodeID, exp.Direction, edgeTypes, visitNeighbor); err != nil {
					return SearchGraphResult{}, pageStorageOpenError(err)
				}
			}
		}

		// Rank expanded hits deterministically for RRF / Graph arm
		hitList := make([]*expandedHit, 0, len(hits))
		for _, h := range hits {
			hitList = append(hitList, h)
		}
		slices.SortFunc(hitList, func(a, b *expandedHit) int {
			if c := cmp.Compare(b.score, a.score); c != 0 {
				return c
			}
			if c := cmp.Compare(a.minHop, b.minHop); c != 0 {
				return c
			}
			return cmp.Compare(a.targetID, b.targetID)
		})
		if len(hitList) > int(candidateK) && candidateK > 0 {
			hitList = hitList[:candidateK]
		}
		boost := float64(exp.Boost)
		if boost <= 0 {
			boost = 1.0
		}
		armCount++
		if opts.FTS == nil && opts.Vector == nil {
			result.Metric = SearchGraphGraph
		}
		for rank, h := range hitList {
			e := getOrCreate(h.targetID)
			e.seedNodeID = h.firstSeedID
			e.edgeID = h.firstEdgeID
			e.hop = h.minHop
			e.convergentPaths = h.convergentPaths
			e.graphScore = float32(h.score)
			e.hasGraph = true
			e.rrfScore += 1.0 / (rrfK + float64(rank+1)/boost)
		}
	}

	// Build candidate rows
	rows := make([]SearchGraphRow, 0, len(fused))
	for _, e := range fused {
		val := float32(e.rrfScore)
		if armCount == 1 {
			switch {
			case e.hasGraph && !e.hasFTS && !e.hasVector:
				val = e.graphScore
			case e.hasFTS && !e.hasVector && !e.hasGraph && opts.RRFK == 0:
				val = e.ftsScore
				if opts.FTS.Scoring == FTSScoringBM25 {
					result.Metric = SearchGraphBM25
				} else {
					result.Metric = SearchGraphFrequency
				}
			case e.hasVector && !e.hasFTS && !e.hasGraph && opts.RRFK == 0:
				val = e.vectorScore
				effectiveMetric := opts.Vector.Metric
				if effectiveMetric == 0 && result.Namespace != nil {
					effectiveMetric = result.Namespace.Metric
				}
				result.Metric = vectorSearchGraphMetric(effectiveMetric)
				result.Direction = SearchGraphLowerFirst
			}
		}
		row := SearchGraphRow{
			NodeID:          e.nodeID,
			TargetID:        e.nodeID,
			EdgeID:          e.edgeID,
			Value:           val,
			Hop:             e.hop,
			ConvergentPaths: e.convergentPaths,
			FTSScore:        e.ftsScore,
			VectorScore:     e.vectorScore,
			GraphScore:      e.graphScore,
		}
		if e.seedNodeID != 0 {
			row.NodeID = e.seedNodeID
		} else {
			row.TargetID = 0
		}
		rows = append(rows, row)
	}

	// 4. Optional Anchor-Distance Reranking (#286)
	if opts.AnchorNodeID != 0 {
		anchorHops := opts.AnchorMaxHops
		if anchorHops == 0 {
			anchorHops = 3
		}
		if anchorHops > maxSearchGraphHops {
			anchorHops = maxSearchGraphHops
		}
		distances, err := computeAnchorDistances(ctx, tx.graph, opts.AnchorNodeID, anchorHops, budget)
		if err != nil {
			return SearchGraphResult{}, pageStorageOpenError(err)
		}
		weight := float64(opts.AnchorWeight)
		if weight <= 0 {
			weight = 1.0
		}
		for i := range rows {
			id := rows[i].NodeID
			if rows[i].TargetID != 0 {
				id = rows[i].TargetID
			}
			if dist, ok := distances[id]; ok {
				rows[i].AnchorDistance = int32(dist)
				rows[i].HasAnchorDistance = true
				delta := float32(weight / float64(1+dist))
				if result.Direction == SearchGraphHigherFirst {
					rows[i].Value += delta
				} else {
					rows[i].Value -= delta
				}
			}
		}
	}

	// 5. Optional Single-Pass Non-Iterative MMR (#285)
	if opts.MMRLambda > 0 && len(rows) > 1 {
		mmrGraph := vectorGraph
		if mmrGraph == nil {
			mmrGraph = tx.graph
		}
		var queryVec []float32
		if opts.Vector != nil {
			queryVec = opts.Vector.Embedding
		}
		if err := applySinglePassMMR(ctx, mmrGraph, rows, queryVec, float64(opts.MMRLambda), budget); err != nil {
			return SearchGraphResult{}, pageStorageOpenError(err)
		}
		result.Direction = SearchGraphHigherFirst
	}

	// Deterministic final sort
	slices.SortFunc(rows, func(a, b SearchGraphRow) int {
		if result.Direction == SearchGraphLowerFirst {
			if c := cmp.Compare(a.Value, b.Value); c != 0 {
				return c
			}
		} else {
			if c := cmp.Compare(b.Value, a.Value); c != 0 {
				return c
			}
		}
		if a.HasAnchorDistance != b.HasAnchorDistance {
			if a.HasAnchorDistance {
				return -1
			}
			return 1
		}
		if a.HasAnchorDistance && a.AnchorDistance != b.AnchorDistance {
			return cmp.Compare(a.AnchorDistance, b.AnchorDistance)
		}
		if c := cmp.Compare(a.NodeID, b.NodeID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.TargetID, b.TargetID); c != 0 {
			return c
		}
		return cmp.Compare(a.EdgeID, b.EdgeID)
	})

	if len(rows) > int(opts.ResultK) {
		rows = rows[:opts.ResultK]
	}
	result.Rows = rows
	if err := budget.check(); err != nil {
		return SearchGraphResult{}, err
	}
	return result, nil
}

func visitSearchGraphAdjacency(
	ctx context.Context,
	graph *store.GraphState,
	nodeID uint64,
	dir SearchGraphDirection,
	edgeTypes []string,
	visit func(edgeID, neighborID uint64, edgeType string) error,
) error {
	doDir := func(outgoing bool) error {
		onEdge := func(edgeID uint64) error {
			edge, lease, err := graph.ReadEdgeOwned(ctx, edgeID)
			if lease != nil {
				defer lease.Release()
			}
			if err != nil || edge == nil {
				return err
			}
			neighborID := edge.TargetID
			if !outgoing {
				neighborID = edge.SourceID
			}
			return visit(edgeID, neighborID, edge.Type)
		}
		if outgoing {
			return graph.VisitOutgoing(ctx, nodeID, onEdge)
		}
		return graph.VisitIncoming(ctx, nodeID, onEdge)
	}
	switch dir {
	case SearchGraphIncoming:
		return doDir(false)
	case SearchGraphBoth:
		if err := doDir(true); err != nil {
			return err
		}
		return doDir(false)
	default:
		return doDir(true)
	}
}

func computeAnchorDistances(ctx context.Context, graph *store.GraphState, anchorID uint64, maxHops uint8, budget *directSearchBudget) (map[uint64]uint8, error) {
	distances := map[uint64]uint8{anchorID: 0}
	type item struct {
		id  uint64
		hop uint8
	}
	queue := []item{{id: anchorID, hop: 0}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.hop >= maxHops {
			continue
		}
		nextHop := cur.hop + 1
		if err := visitSearchGraphAdjacency(ctx, graph, cur.id, SearchGraphBoth, nil, func(_, neighborID uint64, _ string) error {
			if err := budget.add(1); err != nil {
				return err
			}
			if _, seen := distances[neighborID]; !seen {
				distances[neighborID] = nextHop
				if nextHop < maxHops {
					queue = append(queue, item{id: neighborID, hop: nextHop})
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return distances, nil
}

// applySinglePassMMR computes Graphiti-style single-pass non-iterative MMR:
// mmr(i) = λ * rel(i) + (λ - 1) * max_{j != i} cos(c_i, c_j)
// directly over stored candidate vectors inside the pinned read snapshot.
func applySinglePassMMR(ctx context.Context, graph *store.GraphState, rows []SearchGraphRow, queryVec []float32, lambda float64, budget *directSearchBudget) error {
	vecs := make([][]float32, len(rows))
	for i := range rows {
		id := rows[i].NodeID
		if rows[i].TargetID != 0 {
			id = rows[i].TargetID
		}
		node, lease, err := graph.ReadNodeOwned(ctx, id)
		if err != nil {
			if lease != nil {
				lease.Release()
			}
			return err
		}
		if node != nil {
			if v, ok := selectedVector(graph, node); ok {
				vecs[i] = slices.Clone(v)
			}
		}
		if lease != nil {
			lease.Release()
		}
	}
	// Compute relevance term per candidate.
	relevances := make([]float64, len(rows))
	maxScore := 0.0
	for i := range rows {
		if len(queryVec) > 0 && len(vecs[i]) == len(queryVec) {
			sim, err := search.CosineSimilarity(queryVec, vecs[i])
			if err != nil {
				return err
			}
			relevances[i] = sim
		} else {
			v := math.Abs(float64(rows[i].Value))
			if v > maxScore {
				maxScore = v
			}
			relevances[i] = float64(rows[i].Value)
		}
	}
	if len(queryVec) == 0 && maxScore > 0 {
		for i := range relevances {
			relevances[i] /= maxScore
		}
	}
	// Single-pass pairwise max similarity penalty.
	for i := range rows {
		maxSim := 0.0
		if len(vecs[i]) > 0 {
			for j := range rows {
				if i == j || len(vecs[j]) != len(vecs[i]) {
					continue
				}
				if err := budget.add(uint64(len(vecs[i]))); err != nil {
					return err
				}
				sim, err := search.CosineSimilarity(vecs[i], vecs[j])
				if err != nil {
					return err
				}
				if sim > maxSim {
					maxSim = sim
				}
			}
		}
		rows[i].Value = float32(lambda*relevances[i] + (lambda-1.0)*maxSim)
	}
	return nil
}
