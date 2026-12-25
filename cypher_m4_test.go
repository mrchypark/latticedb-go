package latticedb_test

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestMilestone4RRFProceduresShortestPathAndPreparedStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m4.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodePropertyIndex("Person", "name"); err != nil {
		t.Fatalf("CreateNodePropertyIndex: %v", err)
	}

	var a, b, c, d, e latticedb.NodeID
	if err := db.Update(func(tx *latticedb.Tx) error {
		mk := func(name string, r1, r2 int64) (latticedb.NodeID, error) {
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels:     []string{"Person"},
				Properties: map[string]any{"name": name, "r1": r1, "r2": r2},
			})
			return n.ID, err
		}
		var err error
		a, err = mk("Alice", 1, 2)
		if err != nil {
			return err
		}
		b, err = mk("Bob", 2, 1)
		if err != nil {
			return err
		}
		c, err = mk("Carol", 3, 5)
		if err != nil {
			return err
		}
		d, err = mk("Dave", 4, 4)
		if err != nil {
			return err
		}
		e, err = mk("Eve", 5, 3)
		if err != nil {
			return err
		}
		// Diamond + tail: a -> b -> d -> e AND a -> c -> d -> e (2 shortest paths of length 3 from a to e!)
		for _, pair := range [][2]latticedb.NodeID{{a, b}, {b, d}, {a, c}, {c, d}, {d, e}} {
			if _, err := tx.CreateEdge(pair[0], pair[1], "KNOWS", latticedb.CreateEdgeOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	ctx := context.Background()

	// 1. rrf() built-in function
	rrfRes, err := db.Query("MATCH (p:Person) WHERE p.name = 'Alice' RETURN rrf(p.r1, p.r2, null) AS score", nil)
	if err != nil {
		t.Fatalf("Query rrf: %v", err)
	}
	wantRRF := 1.0/61.0 + 1.0/62.0
	if len(rrfRes.Rows) != 1 {
		t.Fatalf("rrf rows = %d, want 1", len(rrfRes.Rows))
	}
	if got, ok := rrfRes.Rows[0]["score"].(float64); !ok || math.Abs(got-wantRRF) > 1e-9 {
		t.Fatalf("rrf score = %v, want %v", rrfRes.Rows[0]["score"], wantRRF)
	}

	// 2. CALL db.*() catalog procedures
	for _, tc := range []struct {
		query string
		col   string
		want  int
	}{
		{"CALL db.labels()", "label", 1},
		{"CALL db.relationshipTypes()", "relationshipType", 1},
		{"CALL db.propertyKeys()", "propertyKey", 3},
		{"CALL db.indexes()", "kind", 1},
	} {
		res, err := db.Query(tc.query, nil)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if len(res.Rows) != tc.want {
			t.Fatalf("%s rows = %d, want %d (%+v)", tc.query, len(res.Rows), tc.want, res.Rows)
		}
	}

	// 3. Bidirectional BFS ShortestPathContext (single + allShortestPaths)
	single, err := db.ShortestPathContext(ctx, a, e, latticedb.ShortestPathOptions{
		EdgeTypes: []string{"KNOWS"},
		Direction: latticedb.SearchGraphOutgoing,
		MaxHops:   5,
	})
	if err != nil {
		t.Fatalf("ShortestPathContext single: %v", err)
	}
	if len(single) != 1 || single[0].Hops != 3 || single[0].NodeIDs[0] != a || single[0].NodeIDs[3] != e {
		t.Fatalf("single shortest path = %+v", single)
	}

	allPaths, err := db.ShortestPathContext(ctx, a, e, latticedb.ShortestPathOptions{
		EdgeTypes: []string{"KNOWS"},
		Direction: latticedb.SearchGraphOutgoing,
		MaxHops:   5,
		AllPaths:  true,
	})
	if err != nil {
		t.Fatalf("ShortestPathContext all: %v", err)
	}
	if len(allPaths) != 2 {
		t.Fatalf("allShortestPaths count = %d, want 2 (%+v)", len(allPaths), allPaths)
	}

	// 4. Prepared Stmt + QueryIterContext streaming cursor
	stmt, err := db.Prepare("MATCH (p:Person) RETURN p.name AS name ORDER BY p.name")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	var names []string
	for row, err := range stmt.QueryIterContext(ctx, nil, latticedb.QueryOptions{}) {
		if err != nil {
			t.Fatalf("QueryIterContext: %v", err)
		}
		name, ok := row.String(0)
		if !ok {
			t.Fatalf("expected string col 0, got %T", row.Value(0))
		}
		names = append(names, name)
	}
	if len(names) != 5 || names[0] != "Alice" || names[4] != "Eve" {
		t.Fatalf("streamed names = %v", names)
	}
}
