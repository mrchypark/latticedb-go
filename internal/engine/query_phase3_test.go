package engine

import "testing"

func TestQueryPhase3Extensions(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	t.Run("create_then_set_and_return", func(t *testing.T) {
		res, err := db.Query(`CREATE (n:Person {name: "Alice"}) SET n.active = true, n:Verified RETURN n.name AS name, n.active AS active, labels(n) AS labels`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["name"] != "Alice" || res.Rows[0]["active"] != true {
			t.Fatalf("unexpected CREATE SET RETURN row: %+v", res.Rows)
		}
	})

	t.Run("chained_set_remove_delete_return", func(t *testing.T) {
		if _, err := db.Query(`CREATE (n:Temp {name: "T1", flag: true})`, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Query(`CREATE (n:Temp {name: "T2", flag: false})`, nil); err != nil {
			t.Fatal(err)
		}

		// MATCH ... SET ... REMOVE ... RETURN ...
		res, err := db.Query(`
			MATCH (n:Temp {name: "T1"})
			SET n.updated = true
			REMOVE n.flag
			RETURN n.updated AS updated, n.flag AS flag
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["updated"] != true || res.Rows[0]["flag"] != nil {
			t.Fatalf("unexpected SET REMOVE RETURN row: %+v", res.Rows)
		}

		// MATCH ... DELETE ... RETURN count(*)
		res, err = db.Query(`
			MATCH (n:Temp)
			DELETE n
			RETURN count(*) AS deleted
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["deleted"] != int64(2) {
			t.Fatalf("unexpected DELETE RETURN row: %+v", res.Rows)
		}
	})

	t.Run("count_subquery_and_variable_exists", func(t *testing.T) {
		err := db.Update(func(tx *Tx) error {
			a, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"User"}, Properties: map[string]any{"name": "A"}})
			if err != nil {
				return err
			}
			b, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"User"}, Properties: map[string]any{"name": "B"}})
			if err != nil {
				return err
			}
			c, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"User"}, Properties: map[string]any{"name": "C"}})
			if err != nil {
				return err
			}
			if _, err := tx.CreateEdge(a.ID, b.ID, "FOLLOWS", CreateEdgeOptions{}); err != nil {
				return err
			}
			if _, err := tx.CreateEdge(b.ID, c.ID, "FOLLOWS", CreateEdgeOptions{}); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		res, err := db.Query(`
			MATCH (u:User)
			WHERE EXISTS { MATCH (u)-[:FOLLOWS*2..2]->(target:User) }
			RETURN u.name AS name, COUNT { MATCH (u)-[:FOLLOWS*1..2]->(reach:User) } AS reachCount
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["name"] != "A" || res.Rows[0]["reachCount"] != int64(2) {
			t.Fatalf("unexpected COUNT/EXISTS rows: %+v", res.Rows)
		}

		// COUNT in WHERE
		res, err = db.Query(`
			MATCH (u:User)
			WHERE COUNT { MATCH (u)-[:FOLLOWS]->(v:User) } = 0
			RETURN u.name AS name
		`, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || res.Rows[0]["name"] != "C" {
			t.Fatalf("unexpected COUNT in WHERE rows: %+v", res.Rows)
		}
	})
}
