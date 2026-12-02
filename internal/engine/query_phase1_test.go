package engine

import (
	"reflect"
	"testing"
)

func TestQueryPhase1Extensions(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]any{
				"name":  "Alice",
				"age":   int64(30),
				"role":  "admin",
				"score": 12.6,
				"tags":  []any{"go", "db", "graph", "vector"},
			},
		})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]any{
				"name":  "Bob",
				"age":   int64(16),
				"role":  "user",
				"score": 4.2,
				"tags":  []any{"rust"},
			},
		})
		if err != nil {
			return err
		}
		carol, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]any{
				"name":  "Carol",
				"age":   int64(10),
				"score": 9.0,
				"tags":  []any{"zig", "c"},
			},
		})
		if err != nil {
			return err
		}
		if _, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{
			Properties: map[string]any{"since": int64(2020), "weight": 0.8},
		}); err != nil {
			return err
		}
		_ = carol
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("generalized_where_lhs", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person)
			WHERE toLower(n.name) CONTAINS "li"
			  AND coalesce(n.role, "guest") IN ["admin", "guest"]
			  AND coalesce(n.role, n.name) IS NOT NULL
			RETURN n.name AS name ORDER BY name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["name"] != "Alice" {
			t.Fatalf("unexpected rows: %+v", res.Rows)
		}

		res, err = db.Query(`
			MATCH (a:Person)
			OPTIONAL MATCH (a)-[:KNOWS]->(b:Person)
			WITH a, b
			WHERE b IS NULL
			RETURN a.name AS name ORDER BY name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 2 || res.Rows[0]["name"] != "Bob" || res.Rows[1]["name"] != "Carol" {
			t.Fatalf("unexpected optional null rows: %+v", res.Rows)
		}
	})

	t.Run("order_by_expressions_and_aliases", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person)
			RETURN toLower(n.name) AS lowered
			ORDER BY lowered DESC
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"carol", "bob", "alice"}
		if len(res.Rows) != len(want) {
			t.Fatalf("got %d rows, want %d", len(res.Rows), len(want))
		}
		for i, w := range want {
			if res.Rows[i]["lowered"] != w {
				t.Fatalf("row %d: got %v, want %v", i, res.Rows[i]["lowered"], w)
			}
		}

		res, err = db.Query(`
			MATCH (n:Person)
			RETURN n.name AS name
			ORDER BY size(n.tags) DESC, n.name ASC
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantNames := []string{"Alice", "Carol", "Bob"}
		for i, w := range wantNames {
			if res.Rows[i]["name"] != w {
				t.Fatalf("row %d: got %v, want %v", i, res.Rows[i]["name"], w)
			}
		}
	})

	t.Run("case_expressions", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person)
			RETURN n.name AS name,
			       CASE WHEN n.age >= 20 THEN "adult" WHEN n.age >= 13 THEN "teen" ELSE "child" END AS bucket,
			       CASE n.role WHEN "admin" THEN 1 WHEN "user" THEN 2 ELSE 0 END AS rank,
			       CASE null WHEN null THEN "yes" END AS nullCheck
			ORDER BY n.name ASC
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows[0]["bucket"] != "adult" || res.Rows[0]["rank"] != int64(1) || res.Rows[0]["nullCheck"] != nil {
			t.Fatalf("unexpected Alice case row: %+v", res.Rows[0])
		}
		if res.Rows[1]["bucket"] != "teen" || res.Rows[1]["rank"] != int64(2) {
			t.Fatalf("unexpected Bob case row: %+v", res.Rows[1])
		}
		if res.Rows[2]["bucket"] != "child" || res.Rows[2]["rank"] != int64(0) {
			t.Fatalf("unexpected Carol case row: %+v", res.Rows[2])
		}

		res, err = db.Query(`
			MATCH (n:Person)
			WHERE CASE WHEN n.age >= 18 THEN "adult" ELSE "minor" END = "adult"
			RETURN n.name AS name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["name"] != "Alice" {
			t.Fatalf("unexpected CASE in WHERE: %+v", res.Rows)
		}
	})

	t.Run("indexing_and_slicing", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person {name: "Alice"})
			RETURN n.tags[0] AS first,
			       n.tags[-1] AS last,
			       n.tags[99] AS oob,
			       n.tags[1..3] AS mid,
			       n.tags[..2] AS prefix,
			       n.name[0..3] AS strSlice,
			       n[$prop] AS dynProp,
			       $matrix[1][0] AS nested
		`, map[string]any{
			"prop":   "role",
			"matrix": []any{[]any{1, 2}, []any{3, 4}},
		})
		if err != nil {
			t.Fatal(err)
		}
		row := res.Rows[0]
		if row["first"] != "go" || row["last"] != "vector" || row["oob"] != nil {
			t.Fatalf("unexpected list index: %+v", row)
		}
		if !reflect.DeepEqual(row["mid"], []any{"db", "graph"}) {
			t.Fatalf("unexpected slice mid: %+v", row["mid"])
		}
		if !reflect.DeepEqual(row["prefix"], []any{"go", "db"}) {
			t.Fatalf("unexpected slice prefix: %+v", row["prefix"])
		}
		if row["strSlice"] != "Ali" || row["dynProp"] != "admin" || row["nested"] != int64(3) {
			t.Fatalf("unexpected string/dyn/nested: %+v", row)
		}
	})

	t.Run("builtin_functions", func(t *testing.T) {
		res, err := db.Query(`
			MATCH (n:Person {name: "Alice"})-[r:KNOWS]->()
			RETURN keys(n) AS nKeys,
			       keys(r) AS rKeys,
			       lTrim("  hi  ") AS lt,
			       rTrim("  hi  ") AS rt,
			       left("hello", 2) AS lf,
			       right("hello", 2) AS rg,
			       reverse("abc") AS rstr,
			       reverse([1, 2, 3]) AS rlist,
			       toBoolean("TRUE") AS tb1,
			       toBoolean("bad") AS tb2,
			       ceil(1.2) AS c,
			       floor(1.8) AS f,
			       round(1.5) AS rnd,
			       sign(-5) AS sg,
			       sqrt(9) AS sq,
			       log10(100) AS l10
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		row := res.Rows[0]
		if !reflect.DeepEqual(row["nKeys"], []any{"age", "name", "role", "score", "tags"}) {
			t.Fatalf("unexpected nKeys: %+v", row["nKeys"])
		}
		if !reflect.DeepEqual(row["rKeys"], []any{"since", "weight"}) {
			t.Fatalf("unexpected rKeys: %+v", row["rKeys"])
		}
		if row["lt"] != "hi  " || row["rt"] != "  hi" || row["lf"] != "he" || row["rg"] != "lo" {
			t.Fatalf("unexpected string funcs: %+v", row)
		}
		if row["rstr"] != "cba" || !reflect.DeepEqual(row["rlist"], []any{int64(3), int64(2), int64(1)}) {
			t.Fatalf("unexpected reverse: %+v", row)
		}
		if row["tb1"] != true || row["tb2"] != nil {
			t.Fatalf("unexpected toBoolean: %+v", row)
		}
		if row["c"] != 2.0 || row["f"] != 1.0 || row["rnd"] != 2.0 || row["sg"] != int64(-1) || row["sq"] != 3.0 || row["l10"] != 2.0 {
			t.Fatalf("unexpected math funcs: %+v", row)
		}

		if _, err := db.Query(`RETURN sqrt(-1) AS bad`, nil); err == nil {
			t.Fatal("expected sqrt(-1) to return domain error")
		}
	})
}
