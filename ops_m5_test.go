package latticedb_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestMilestone5WorkerProfileCheckCatalogImportAndMacros(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m5.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()

	// 1. Bulk ImportJSONLContext
	jsonl := strings.Join([]string{
		`{"kind":"node","id":10,"labels":["Doc"],"properties":{"title":"Alpha","score":10}}`,
		`{"kind":"node","id":20,"labels":["Doc"],"properties":{"title":"Beta","score":25}}`,
		`{"kind":"edge","id":100,"type":"CITES","source_id":10,"target_id":20,"properties":{"weight":2}}`,
	}, "\n")
	stats, err := db.ImportJSONLContext(ctx, strings.NewReader(jsonl), latticedb.ImportOptions{BatchSize: 2})
	if err != nil {
		t.Fatalf("ImportJSONLContext: %v", err)
	}
	if stats.NodesImported != 2 || stats.EdgesImported != 1 {
		t.Fatalf("ImportStats = %+v, want 2 nodes, 1 edge", stats)
	}

	if err := db.CreateNodePropertyIndex("Doc", "title"); err != nil {
		t.Fatalf("CreateNodePropertyIndex: %v", err)
	}
	if err := db.CreateFTSIndex(latticedb.FTSIndexDefinition{
		Name:     "doc_title",
		Kind:     latticedb.FTSIndexNode,
		Scope:    "Doc",
		Property: "title",
	}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}

	// 2. CheckContext cross-integrity verification
	report, err := db.CheckContext(ctx)
	if err != nil {
		t.Fatalf("CheckContext: %v", err)
	}
	if !report.OK || report.Nodes != 2 || report.Edges != 1 || report.NodePropertyIndexes != 1 || report.FTSIndexes != 1 {
		t.Fatalf("CheckReport = %+v", report)
	}

	// 3. SchemaCatalogContext
	cat, err := db.SchemaCatalogContext(ctx)
	if err != nil {
		t.Fatalf("SchemaCatalogContext: %v", err)
	}
	if len(cat.Labels) != 1 || cat.Labels[0] != "Doc" || len(cat.RelationshipTypes) != 1 || cat.RelationshipTypes[0] != "CITES" {
		t.Fatalf("SchemaCatalog = %+v", cat)
	}

	// 4. ProfileContext
	profRes, profile, err := db.ProfileContext(ctx, "MATCH (d:Doc) WHERE d.title = 'Alpha' RETURN d.score AS score", nil, latticedb.QueryOptions{})
	if err != nil {
		t.Fatalf("ProfileContext: %v", err)
	}
	if len(profRes.Rows) != 1 || profile.ResultRows != 1 || profile.Explanation == nil || profile.TotalTime <= 0 {
		t.Fatalf("Profile = %+v", profile)
	}

	// 5. MacroRegistry deterministic scalar macros
	macros := latticedb.NewMacroRegistry()
	if err := macros.Register("bad_rec", []string{"x"}, "bad_rec(x) + 1"); err == nil {
		t.Fatalf("expected recursive macro registration to fail")
	}
	if err := macros.Register("boost_score", []string{"x", "factor"}, "x * factor + 5"); err != nil {
		t.Fatalf("Register macro: %v", err)
	}
	expanded, err := macros.Expand("MATCH (d:Doc) WHERE d.title = 'Alpha' RETURN boost_score(d.score, 2) AS boosted")
	if err != nil {
		t.Fatalf("Expand macro: %v", err)
	}
	macroRes, err := db.Query(expanded, nil)
	if err != nil {
		t.Fatalf("Query expanded macro (%s): %v", expanded, err)
	}
	if len(macroRes.Rows) != 1 || macroRes.Rows[0]["boosted"] != int64(25) {
		t.Fatalf("macro query result = %+v, want 25", macroRes.Rows)
	}

	// 6. Reactive ChangefeedWorker with IgnoreProperties feedback-loop protection
	if err := db.Update(func(tx *latticedb.Tx) error {
		if err := tx.PublishStream("changes", "prop_updated", map[string]any{"property": "title", "node_id": int64(1)}); err != nil {
			return err
		}
		// Should be ignored because "embedding" is in IgnoreProperties!
		if err := tx.PublishStream("changes", "prop_updated", map[string]any{"property": "embedding", "node_id": int64(1)}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("PublishStream: %v", err)
	}

	var handled []any
	worker, err := db.NewChangefeedWorker(latticedb.ChangefeedWorkerOptions{
		Stream:           "changes",
		Consumer:         "embedder",
		BatchLimit:       10,
		Kinds:            []string{"prop_updated"},
		IgnoreProperties: []string{"embedding"},
		Handler: func(ctx context.Context, tx *latticedb.Tx, records []latticedb.StreamRecord) error {
			for _, rec := range records {
				handled = append(handled, rec.Payload)
			}
			// Simulate worker writing an enrichment event that would otherwise loop
			return tx.PublishStream("changes", "prop_updated", map[string]any{"property": "embedding", "node_id": int64(1)})
		},
	})
	if err != nil {
		t.Fatalf("NewChangefeedWorker: %v", err)
	}
	processed, err := worker.Drain(ctx, 5)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if processed != 1 || len(handled) != 1 {
		t.Fatalf("expected exactly 1 non-ignored event processed (no loop), got processed=%d handled=%v", processed, handled)
	}
}
