package latticedb_test

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestPropertyRangeInAndCompositeIndexes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "range.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := db.CreateNodePropertyIndex("Event", "observed_at"); err != nil {
		t.Fatalf("CreateNodePropertyIndex observed_at: %v", err)
	}
	if err := db.CreateNodePropertyIndex("Event", "kind"); err != nil {
		t.Fatalf("CreateNodePropertyIndex kind: %v", err)
	}
	if err := db.CreateNodePropertyIndex("Event", "name"); err != nil {
		t.Fatalf("CreateNodePropertyIndex name: %v", err)
	}
	if err := db.CreateNodeCompositePropertyIndex("Event", "space_id", "observed_at"); err != nil {
		t.Fatalf("CreateNodeCompositePropertyIndex: %v", err)
	}

	type seed struct {
		space string
		kind  string
		name  string
		ts    int64
	}
	seeds := []seed{
		{"s1", "note", "alpha-1", 100},
		{"s1", "task", "alpha-2", 200},
		{"s1", "fact", "beta-1", 300},
		{"s2", "note", "alpha-3", 150},
		{"s2", "fact", "gamma-1", 250},
		{"s2", "task", "beta-2", 350},
	}
	ids := make([]latticedb.NodeID, len(seeds))
	if err := db.Update(func(tx *latticedb.Tx) error {
		for i, s := range seeds {
			node, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels: []string{"Event"},
				Properties: map[string]any{
					"space_id":    s.space,
					"kind":        s.kind,
					"name":        s.name,
					"observed_at": s.ts,
				},
			})
			if err != nil {
				return err
			}
			ids[i] = node.ID
		}
		// Read-your-writes range check inside uncommitted write transaction
		got, err := tx.FindNodesByLabelPropertyRange("Event", "observed_at", latticedb.PropertyRangeOptions{
			Min:          int64(150),
			HasMin:       true,
			MinInclusive: true,
			Max:          int64(300),
			HasMax:       true,
			MaxInclusive: true,
		})
		if err != nil {
			return err
		}
		want := []latticedb.NodeID{ids[3], ids[1], ids[4], ids[2]}
		if !slices.Equal(got, want) {
			t.Fatalf("uncommitted range = %v, want %v", got, want)
		}
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Reopen to verify disk persistence of range & composite indexes
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db, err = latticedb.Open(path, latticedb.OpenOptions{})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer db.Close()

	// 1. Direct ascending & descending bounded top-K range scan
	if err := db.View(func(tx *latticedb.Tx) error {
		desc, err := tx.FindNodesByLabelPropertyRange("Event", "observed_at", latticedb.PropertyRangeOptions{
			Min:          int64(100),
			HasMin:       true,
			MinInclusive: true,
			Max:          int64(350),
			HasMax:       true,
			MaxInclusive: true,
			Descending:   true,
			Limit:        2,
		})
		if err != nil {
			return err
		}
		wantDesc := []latticedb.NodeID{ids[5], ids[2]}
		if !slices.Equal(desc, wantDesc) {
			t.Fatalf("descending top-2 = %v, want %v", desc, wantDesc)
		}

		// 2. Prefix scan
		pref, err := tx.FindNodesByLabelPropertyRange("Event", "name", latticedb.PropertyRangeOptions{
			Prefix:    "alpha-",
			HasPrefix: true,
		})
		if err != nil {
			return err
		}
		wantPref := []latticedb.NodeID{ids[0], ids[1], ids[3]}
		if !slices.Equal(pref, wantPref) {
			t.Fatalf("prefix scan = %v, want %v", pref, wantPref)
		}

		// 3. Composite (space_id, observed_at) range scan
		comp, err := tx.FindNodesByLabelCompositePropertyRange("Event", "space_id", "s1", "observed_at", latticedb.PropertyRangeOptions{
			Min:          int64(150),
			HasMin:       true,
			MinInclusive: true,
			Max:          int64(300),
			HasMax:       true,
			MaxInclusive: true,
		})
		if err != nil {
			return err
		}
		wantComp := []latticedb.NodeID{ids[1], ids[2]}
		if !slices.Equal(comp, wantComp) {
			t.Fatalf("composite range = %v, want %v", comp, wantComp)
		}
		return nil
	}); err != nil {
		t.Fatalf("View: %v", err)
	}

	// 4. Cypher WHERE IN uses property index and shows in Explain
	ctx := context.Background()
	expIn, err := db.ExplainContext(ctx, "MATCH (e:Event) WHERE e.kind IN $kinds RETURN id(e)", map[string]any{"kinds": []any{"note", "fact"}}, latticedb.QueryOptions{})
	if err != nil {
		t.Fatalf("Explain IN: %v", err)
	}
	if !strings.Contains(expIn.Root.Children[0].Access, "node_property_in:Event.kind") {
		t.Fatalf("Explain IN access = %q, want node_property_in:Event.kind", expIn.Root.Children[0].Access)
	}
	resIn, err := db.Query("MATCH (e:Event) WHERE e.kind IN $kinds RETURN id(e) ORDER BY id(e)", map[string]any{"kinds": []any{"note", "fact"}})
	if err != nil {
		t.Fatalf("Query IN: %v", err)
	}
	if len(resIn.Rows) != 4 {
		t.Fatalf("Query IN rows = %d, want 4", len(resIn.Rows))
	}

	// 5. Cypher WHERE range uses property index and shows in Explain
	expRange, err := db.ExplainContext(ctx, "MATCH (e:Event) WHERE e.observed_at >= $start AND e.observed_at <= $end RETURN id(e)", map[string]any{"start": int64(200), "end": int64(300)}, latticedb.QueryOptions{})
	if err != nil {
		t.Fatalf("Explain range: %v", err)
	}
	if !strings.Contains(expRange.Root.Children[0].Access, "node_property_range:Event.observed_at") {
		t.Fatalf("Explain range access = %q, want node_property_range:Event.observed_at", expRange.Root.Children[0].Access)
	}
	resRange, err := db.Query("MATCH (e:Event) WHERE e.observed_at >= $start AND e.observed_at <= $end RETURN id(e)", map[string]any{"start": int64(200), "end": int64(300)})
	if err != nil {
		t.Fatalf("Query range: %v", err)
	}
	if len(resRange.Rows) != 3 {
		t.Fatalf("Query range rows = %d, want 3", len(resRange.Rows))
	}

	// 6. Cypher WHERE composite (space_id = $s AND observed_at >= $start) uses composite index and shows in Explain
	expComp, err := db.ExplainContext(ctx, "MATCH (e:Event) WHERE e.space_id = $s AND e.observed_at >= $start RETURN id(e)", map[string]any{"s": "s2", "start": int64(200)}, latticedb.QueryOptions{})
	if err != nil {
		t.Fatalf("Explain composite: %v", err)
	}
	if !strings.Contains(expComp.Root.Children[0].Access, "node_property_composite:Event.(space_id,observed_at)") {
		t.Fatalf("Explain composite access = %q, want node_property_composite:Event.(space_id,observed_at)", expComp.Root.Children[0].Access)
	}
	resComp, err := db.Query("MATCH (e:Event) WHERE e.space_id = $s AND e.observed_at >= $start RETURN id(e)", map[string]any{"s": "s2", "start": int64(200)})
	if err != nil {
		t.Fatalf("Query composite: %v", err)
	}
	if len(resComp.Rows) != 2 {
		t.Fatalf("Query composite rows = %d, want 2", len(resComp.Rows))
	}
}
