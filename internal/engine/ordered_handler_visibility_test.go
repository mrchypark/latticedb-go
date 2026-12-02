package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestOrderedItemsHandlerMakesIndexedFTSAndStreamOffsetVisible(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-handler-visibility")
	db, err := Open(path, OpenOptions{
		Create:        true,
		PageStorage:   true,
		FTSProperties: []string{"text"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		t.Fatal(err)
	}

	rejection := errors.New("reject item")
	var handlerNodeID uint64
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
		{Apply: func(*Tx) error { return rejection }, OnReject: func(tx *Tx, cause error) error {
			if !errors.Is(cause, rejection) {
				return cause
			}
			node, err := tx.CreateNode(CreateNodeOptions{
				Labels: []string{"Item"},
				Properties: map[string]any{
					"key":  "handler-key",
					"text": "handlerneedle",
				},
			})
			if err != nil {
				return err
			}
			handlerNodeID = node.ID
			return tx.SetStreamOffset("events", "worker", 7)
		}},
		{Apply: func(tx *Tx) error {
			indexed, err := tx.Query(`MATCH (n:Item) WHERE n.key = "handler-key" RETURN n`, nil)
			if err != nil || len(indexed.Rows) != 1 || indexed.Rows[0]["n"].(Node).ID != handlerNodeID {
				return errors.New("handler property-index state is not visible")
			}
			fts, err := tx.Query(`MATCH (n:Item) WHERE n.text @@ "handlerneedle" RETURN n`, nil)
			if err != nil || len(fts.Rows) != 1 || fts.Rows[0]["n"].(Node).ID != handlerNodeID {
				return errors.New("handler full-text state is not visible")
			}
			offset, found := tx.graph.Streams.GetOffset("events", "worker")
			if !found || offset != 7 {
				return errors.New("handler stream offset is not visible")
			}
			return nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Outcome != OrderedUpdateRejected || results[0].CommitID != 0 || results[1].Outcome != OrderedUpdateCommitted || results[1].CommitID != 3 {
		t.Fatalf("results = %+v", results)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, OpenOptions{PageStorage: true, FTSProperties: []string{"text"}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if result, err := db.Query(`MATCH (n:Item) WHERE n.key = "handler-key" RETURN n`, nil); err != nil || len(result.Rows) != 1 || result.Rows[0]["n"].(Node).ID != handlerNodeID {
		t.Fatalf("reopened indexed rows = %#v, %v", result.Rows, err)
	}
	if result, err := db.Query(`MATCH (n:Item) WHERE n.text @@ "handlerneedle" RETURN n`, nil); err != nil || len(result.Rows) != 1 || result.Rows[0]["n"].(Node).ID != handlerNodeID {
		t.Fatalf("reopened FTS rows = %#v, %v", result.Rows, err)
	}
	if offset, found, err := db.GetStreamOffset("events", "worker"); err != nil || !found || offset != 7 {
		t.Fatalf("reopened stream offset = %d, %t, %v", offset, found, err)
	}
}
