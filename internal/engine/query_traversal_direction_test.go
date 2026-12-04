package engine

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestPageTraversalBoundEndpointDirectionAndSelfLoop(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	var incoming, parallel, self uint64
	if err := db.Update(func(tx *Tx) error {
		source, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Source"}, Properties: map[string]any{"name": "source"}})
		if err != nil {
			return err
		}
		seed, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		first, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"name": "first"}})
		if err != nil {
			return err
		}
		second, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"name": "second"}})
		if err != nil {
			return err
		}
		if _, err := tx.CreateEdge(source.ID, seed.ID, "SEED", CreateEdgeOptions{}); err != nil {
			return err
		}
		if edge, err := tx.CreateEdge(first.ID, source.ID, "LINK", CreateEdgeOptions{}); err != nil {
			return err
		} else {
			incoming = edge.ID
		}
		if edge, err := tx.CreateEdge(second.ID, source.ID, "LINK", CreateEdgeOptions{}); err != nil {
			return err
		} else {
			parallel = edge.ID
		}
		if edge, err := tx.CreateEdge(source.ID, source.ID, "LINK", CreateEdgeOptions{}); err != nil {
			return err
		} else {
			self = edge.ID
		}
		return nil
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}

	queries := []struct {
		name  string
		query string
		want  []map[string]any
	}{
		{
			name:  "incoming",
			query: `MATCH (source:Source)-[:SEED]->(), (source)<-[edge:LINK]-(origin) RETURN id(edge) AS edgeID, origin.name AS name`,
			want: []map[string]any{
				{"edgeID": int64(incoming), "name": "first"},
				{"edgeID": int64(parallel), "name": "second"},
				{"edgeID": int64(self), "name": "source"},
			},
		},
		{
			name:  "reverse and self-loop",
			query: `MATCH (source:Source)-[:SEED]->(), (source)-[edge:LINK]-(origin) RETURN id(edge) AS edgeID, origin.name AS name`,
			want: []map[string]any{
				{"edgeID": int64(self), "name": "source"},
				{"edgeID": int64(incoming), "name": "first"},
				{"edgeID": int64(parallel), "name": "second"},
			},
		},
	}
	run := func(t *testing.T, db *DB) {
		t.Helper()
		for _, query := range queries {
			t.Run(query.name, func(t *testing.T) {
				read, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				got, err := read.Query(query.query, nil)
				if rollbackErr := read.Rollback(); rollbackErr != nil && err == nil {
					err = rollbackErr
				}
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.Rows, query.want) {
					t.Fatalf("read-only rows = %#v, want %#v", got.Rows, query.want)
				}

				write, err := db.Begin(false)
				if err != nil {
					t.Fatal(err)
				}
				writable, err := write.Query(query.query, nil)
				if rollbackErr := write.Rollback(); rollbackErr != nil && err == nil {
					err = rollbackErr
				}
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(writable, got) {
					t.Fatalf("writable result = %#v, read-only result = %#v", writable, got)
				}
			})
		}
	}

	run(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run(t, db)
}
