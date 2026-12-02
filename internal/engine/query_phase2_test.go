package engine

import (
	"reflect"
	"testing"
)

func TestQueryPhase2Extensions(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]any{"name": "Alice", "age": int64(30), "tags": []any{"go", "db", "graph"}, "scores": []any{int64(10), int64(20)}},
		})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]any{"name": "Bob", "age": int64(25), "tags": []any{"rust", "db"}, "scores": []any{int64(5), int64(15)}},
		})
		if err != nil {
			return err
		}
		carol, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]any{"name": "Carol", "age": int64(20), "tags": []any{"zig"}, "scores": []any{int64(0), int64(8)}},
		})
		if err != nil {
			return err
		}
		if _, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{Properties: map[string]any{"since": int64(2020)}}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(bob.ID, carol.ID, "KNOWS", CreateEdgeOptions{Properties: map[string]any{"since": int64(2022)}}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("path_binding_and_functions", func(t *testing.T) {
		res, err := db.Query(`
			MATCH p = (a:Person {name: "Alice"})-[:KNOWS*1..2]->(b:Person)
			WHERE length(p) = 2
			RETURN b.name AS dest,
			       length(p) AS hops,
			       [n IN nodes(p) | n.name] AS names,
			       [r IN relationships(p) | r.since] AS sinces
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1: %+v", len(res.Rows), res.Rows)
		}
		row := res.Rows[0]
		if row["dest"] != "Carol" || row["hops"] != int64(2) {
			t.Fatalf("unexpected dest/hops: %+v", row)
		}
		if !reflect.DeepEqual(row["names"], []any{"Alice", "Bob", "Carol"}) {
			t.Fatalf("unexpected path node names: %+v", row["names"])
		}
		if !reflect.DeepEqual(row["sinces"], []any{int64(2020), int64(2022)}) {
			t.Fatalf("unexpected path edge sinces: %+v", row["sinces"])
		}

		// 0-hop path should have 1 node and 0 relationships
		res, err = db.Query(`
			MATCH p = (a:Person {name: "Alice"})-[:KNOWS*0..1]->(b:Person)
			WHERE length(p) = 0
			RETURN size(nodes(p)) AS nCount, size(relationships(p)) AS eCount
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["nCount"] != int64(1) || res.Rows[0]["eCount"] != int64(0) {
			t.Fatalf("unexpected 0-hop path: %+v", res.Rows)
		}

		// startNode and endNode
		res, err = db.Query(`
			MATCH ()-[r:KNOWS {since: 2020}]->()
			RETURN startNode(r)["name"] AS s, endNode(r)["name"] AS e
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["s"] != "Alice" || res.Rows[0]["e"] != "Bob" {
			t.Fatalf("unexpected startNode/endNode: %+v", res.Rows)
		}
	})

	t.Run("list_comprehensions_and_predicates", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person)
			WHERE any(t IN n.tags WHERE t = "db")
			  AND all(s IN n.scores WHERE s > 0)
			  AND none(t IN n.tags WHERE t = "bad")
			  AND single(t IN n.tags WHERE t = "db")
			RETURN n.name AS name,
			       [t IN n.tags WHERE t <> "db" | toUpper(t)] AS otherTags,
			       any(t IN n.tags WHERE t = "go") AS hasGo
			ORDER BY name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows, want 2: %+v", len(res.Rows), res.Rows)
		}
		if res.Rows[0]["name"] != "Alice" || res.Rows[0]["hasGo"] != true {
			t.Fatalf("unexpected Alice row: %+v", res.Rows[0])
		}
		if !reflect.DeepEqual(res.Rows[0]["otherTags"], []any{"GO", "GRAPH"}) {
			t.Fatalf("unexpected Alice otherTags: %+v", res.Rows[0]["otherTags"])
		}
		if res.Rows[1]["name"] != "Bob" || res.Rows[1]["hasGo"] != false {
			t.Fatalf("unexpected Bob row: %+v", res.Rows[1])
		}
		if !reflect.DeepEqual(res.Rows[1]["otherTags"], []any{"RUST"}) {
			t.Fatalf("unexpected Bob otherTags: %+v", res.Rows[1]["otherTags"])
		}
	})

	t.Run("map_projections", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person {name: "Alice"})
			RETURN n { .name, tagCount: size(n.tags), .* } AS info
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		info, ok := res.Rows[0]["info"].(map[string]any)
		if !ok {
			t.Fatalf("expected map, got %T", res.Rows[0]["info"])
		}
		if info["name"] != "Alice" || info["age"] != int64(30) || info["tagCount"] != int64(3) {
			t.Fatalf("unexpected map projection: %+v", info)
		}
	})

	t.Run("regex_matching", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person)
			WHERE n.name =~ "(?i)al.*" OR toLower(n.name) =~ "car.*"
			RETURN n.name AS name ORDER BY name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 2 || res.Rows[0]["name"] != "Alice" || res.Rows[1]["name"] != "Carol" {
			t.Fatalf("unexpected regex rows: %+v", res.Rows)
		}

		// Anchored full-string check: "Ali" should NOT match "Alice"
		res, err = db.Query(`
			MATCH (n:Person)
			WHERE n.name =~ "Ali"
			RETURN n.name AS name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected anchored regex not to match prefix, got %+v", res.Rows)
		}

		if _, err := db.Query(`MATCH (n:Person) WHERE n.name =~ "[invalid" RETURN n`, nil); err == nil {
			t.Fatal("expected invalid regex to return error")
		}
	})
}
