package latticedb_test

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/latticedb-go/internal/search"
)

func TestVectorCosineDotAndPreFilteredSearch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vec.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{
		Create:           true,
		EnableVector:     true,
		VectorDimensions: 3,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.CreateFTSIndex(latticedb.FTSIndexDefinition{
		Name:     "doc_body",
		Kind:     latticedb.FTSIndexNode,
		Scope:    "Doc",
		Property: "body",
	}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}

	var ids [4]latticedb.NodeID
	if err := db.Update(func(tx *latticedb.Tx) error {
		docs := []struct {
			body string
			vec  []float32
		}{
			{"graph database vector search", []float32{1, 0, 0}},
			{"graph database memory", []float32{2, 0, 0}},     // parallel to [1,0,0] -> cosine dist 0, L2 dist 1
			{"vector search engine", []float32{0.7, 0.7, 0}},  // 45 deg
			{"unrelated cooking recipe", []float32{0, 0, 1}},  // orthogonal
		}
		for i, d := range docs {
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels:     []string{"Doc"},
				Properties: map[string]any{"body": d.body},
			})
			if err != nil {
				return err
			}
			if err := tx.SetVector(n.ID, "embedding", d.vec); err != nil {
				return err
			}
			if err := tx.FTSIndex(n.ID, d.body); err != nil {
				return err
			}
			ids[i] = n.ID
		}
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// 1. Cosine distance: [2,0,0] has cosine distance 0 to [1,0,0]
	cosRes, err := db.VectorSearch([]float32{1, 0, 0}, latticedb.VectorSearchOptions{
		K:      3,
		Exact:  true,
		Metric: latticedb.VectorMetricCosine,
	})
	if err != nil {
		t.Fatalf("VectorSearch Cosine: %v", err)
	}
	if len(cosRes) != 3 || math.Abs(float64(cosRes[0].Distance)) > 1e-5 || math.Abs(float64(cosRes[1].Distance)) > 1e-5 {
		t.Fatalf("Cosine top-2 expected ~0 distance: %+v", cosRes)
	}

	// 2. Dot product: [2,0,0] has dot product 2 (distance -2), ranking #1 ahead of [1,0,0] (-1)
	dotRes, err := db.VectorSearch([]float32{1, 0, 0}, latticedb.VectorSearchOptions{
		K:      2,
		Exact:  true,
		Metric: latticedb.VectorMetricDotProduct,
	})
	if err != nil {
		t.Fatalf("VectorSearch Dot: %v", err)
	}
	if len(dotRes) != 2 || dotRes[0].NodeID != ids[1] {
		t.Fatalf("Dot top-1 expected node %d, got %+v", ids[1], dotRes)
	}

	// 3. Pre-filtered exact cosine search via AllowedNodeIDs (#284)
	preVec, err := db.VectorSearch([]float32{1, 0, 0}, latticedb.VectorSearchOptions{
		K:              2,
		Exact:          true,
		Metric:         latticedb.VectorMetricCosine,
		AllowedNodeIDs: []latticedb.NodeID{ids[2], ids[3]},
	})
	if err != nil {
		t.Fatalf("Pre-filtered VectorSearch: %v", err)
	}
	if len(preVec) != 2 || preVec[0].NodeID != ids[2] || preVec[1].NodeID != ids[3] {
		t.Fatalf("Pre-filtered vector results = %+v, want [%d, %d]", preVec, ids[2], ids[3])
	}

	// 4. Pre-filtered named FTS search (#284)
	preFTS, err := db.FTSSearchIndex("doc_body", "graph database", latticedb.FTSSearchOptions{
		Limit:          1,
		Scoring:        latticedb.FTSScoringBM25,
		AllowedNodeIDs: []latticedb.NodeID{ids[1], ids[2]},
	})
	if err != nil {
		t.Fatalf("Pre-filtered FTSSearchIndex: %v", err)
	}
	if len(preFTS) != 1 || preFTS[0].EntityID != ids[1] {
		t.Fatalf("Pre-filtered named FTS = %+v, want [%d]", preFTS, ids[1])
	}

	// 5. SQ8 quantization sanity & conservative lower bound
	q := []float32{1.0, 0.2, -0.5, 0.8}
	v := []float32{0.9, 0.1, -0.4, 0.7}
	qv := search.SQ8Quantize(v)
	approx, lower := search.SQ8L2Distance(q, qv)
	exactSq, _ := search.SquaredVectorDistance(q, v)
	exact := math.Sqrt(exactSq)
	if lower > exact+1e-6 || math.Abs(approx-exact) > 0.05 {
		t.Fatalf("SQ8 approx=%f lower=%f exact=%f", approx, lower, exact)
	}
}

func TestSearchGraphHybridRRFMMRAndMultiHopHubCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hybrid.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{
		Create:           true,
		EnableVector:     true,
		VectorDimensions: 3,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.CreateFTSIndex(latticedb.FTSIndexDefinition{
		Name:     "mem_text",
		Kind:     latticedb.FTSIndexNode,
		Scope:    "Memory",
		Property: "text",
	}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}

	var seedA, seedB, targetConv, hop2, hubNode latticedb.NodeID
	var hubLeaves []latticedb.NodeID
	if err := db.Update(func(tx *latticedb.Tx) error {
		mk := func(label, text string, vec []float32) (latticedb.NodeID, error) {
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels:     []string{label},
				Properties: map[string]any{"text": text},
			})
			if err != nil {
				return 0, err
			}
			if vec != nil {
				if err := tx.SetVector(n.ID, "embedding", vec); err != nil {
					return 0, err
				}
			}
			if err := tx.FTSIndex(n.ID, text); err != nil {
				return 0, err
			}
			return n.ID, nil
		}
		var err error
		seedA, err = mk("Memory", "latticedb hybrid graph search", []float32{1, 0, 0})
		if err != nil {
			return err
		}
		seedB, err = mk("Memory", "latticedb hybrid graph search duplicate", []float32{0.99, 0.01, 0})
		if err != nil {
			return err
		}
		targetConv, err = mk("Memory", "diverse vector storage engine", []float32{0, 1, 0})
		if err != nil {
			return err
		}
		hop2, err = mk("Memory", "second hop entity", []float32{0, 0, 1})
		if err != nil {
			return err
		}
		hubNode, err = mk("Memory", "hub node", []float32{0.5, 0.5, 0})
		if err != nil {
			return err
		}
		// Convergent edges: both seedA and seedB connect to targetConv (one outgoing, one incoming!)
		if _, err := tx.CreateEdge(seedA, targetConv, "RELATES_TO", latticedb.CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(targetConv, seedB, "MENTIONS", latticedb.CreateEdgeOptions{}); err != nil {
			return err
		}
		// 2-hop edge from targetConv -> hop2
		if _, err := tx.CreateEdge(targetConv, hop2, "RELATES_TO", latticedb.CreateEdgeOptions{}); err != nil {
			return err
		}
		// Hub fanout: 20 outgoing edges from hubNode
		for i := 0; i < 20; i++ {
			leaf, err := mk("Memory", "leaf", []float32{0, 0, 1})
			if err != nil {
				return err
			}
			if _, err := tx.CreateEdge(hubNode, leaf, "RELATES_TO", latticedb.CreateEdgeOptions{}); err != nil {
				return err
			}
			hubLeaves = append(hubLeaves, leaf)
		}
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	ctx := context.Background()

	// 1. Multi-arm FTS (named index) + Vector (Cosine) + Rank-Space RRF (#284, #285)
	resHybrid, err := db.SearchGraphContext(ctx, latticedb.SearchGraphOptions{
		FTS: &latticedb.SearchGraphFTS{
			Text:      "latticedb hybrid",
			IndexName: "mem_text",
			Scoring:   latticedb.FTSScoringBM25,
			Boost:     2.0,
		},
		Vector: &latticedb.SearchGraphVector{
			Embedding: []float32{1, 0, 0},
			Metric:    latticedb.VectorMetricCosine,
			Boost:     1.0,
		},
		CandidateK: 5,
		ResultK:    3,
		RRFK:       60,
	})
	if err != nil {
		t.Fatalf("SearchGraphContext hybrid: %v", err)
	}
	if resHybrid.Metric != latticedb.SearchGraphRRF || len(resHybrid.Rows) == 0 {
		t.Fatalf("expected RRF rows, got %+v", resHybrid)
	}
	if resHybrid.Rows[0].FTSScore == 0 && resHybrid.Rows[0].VectorScore == 0 {
		t.Fatalf("expected per-arm provenance scores, got %+v", resHybrid.Rows[0])
	}

	// 2. Single-pass MMR diversity reranking (#285)
	resMMR, err := db.SearchGraphContext(ctx, latticedb.SearchGraphOptions{
		Vector: &latticedb.SearchGraphVector{
			Embedding: []float32{0.7, 0.7, 0},
			Metric:    latticedb.VectorMetricCosine,
		},
		CandidateK: 5,
		ResultK:    3,
		MMRLambda:  0.5,
	})
	if err != nil {
		t.Fatalf("SearchGraphContext MMR: %v", err)
	}
	if len(resMMR.Rows) != 3 {
		t.Fatalf("MMR expected 3 rows, got %d", len(resMMR.Rows))
	}

	// 3. Bidirectional, multi-edge-type, 2-hop expansion + convergent paths + anchor distance (#286)
	resExp, err := db.SearchGraphContext(ctx, latticedb.SearchGraphOptions{
		Expand: &latticedb.SearchGraphExpansion{
			EdgeTypes:        []string{"RELATES_TO", "MENTIONS"},
			Direction:        latticedb.SearchGraphBoth,
			MaxHops:          2,
			MaxPerNodeFanout: 5,
			SeedNodeIDs:      []latticedb.NodeID{seedA, seedB},
		},
		AnchorNodeID:  hop2,
		AnchorMaxHops: 3,
		AnchorWeight:  0.5,
		CandidateK:    10,
		ResultK:       10,
	})
	if err != nil {
		t.Fatalf("SearchGraphContext multi-hop: %v", err)
	}
	foundConv := false
	foundHop2 := false
	for _, r := range resExp.Rows {
		if r.TargetID == targetConv {
			foundConv = true
			if r.ConvergentPaths < 2 || r.Hop != 1 {
				t.Fatalf("expected targetConv ConvergentPaths>=2 and Hop=1, got %+v", r)
			}
			if !r.HasAnchorDistance || r.AnchorDistance != 1 {
				t.Fatalf("expected targetConv AnchorDistance=1, got %+v", r)
			}
		}
		if r.TargetID == hop2 {
			foundHop2 = true
			if r.Hop != 2 || !r.HasAnchorDistance || r.AnchorDistance != 0 {
				t.Fatalf("expected hop2 Hop=2 and AnchorDistance=0, got %+v", r)
			}
		}
	}
	if !foundConv || !foundHop2 {
		t.Fatalf("missing expected expanded targets: foundConv=%v foundHop2=%v rows=%+v", foundConv, foundHop2, resExp.Rows)
	}

	// 4. Hub protection: MaxPerNodeFanout=3 caps hubNode to 3 leaves instead of 20 (#286)
	resHub, err := db.SearchGraphContext(ctx, latticedb.SearchGraphOptions{
		Expand: &latticedb.SearchGraphExpansion{
			EdgeType:         "RELATES_TO",
			Direction:        latticedb.SearchGraphOutgoing,
			MaxHops:          1,
			MaxPerNodeFanout: 3,
			SeedNodeIDs:      []latticedb.NodeID{hubNode},
		},
		CandidateK: 20,
		ResultK:    20,
	})
	if err != nil {
		t.Fatalf("SearchGraphContext hub cap: %v", err)
	}
	if len(resHub.Rows) != 3 {
		t.Fatalf("hub cap expected 3 rows, got %d", len(resHub.Rows))
	}
}
