package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestOrderedGroupRollbackIDDeterminism(t *testing.T) {
	ctx := context.Background()

	applyNodeAndEdge := func(tx *Tx, idx int) error {
		n, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Item"},
			Properties: map[string]any{"seq": int64(idx)},
		})
		if err != nil {
			return err
		}
		if idx > 0 {
			res, err := tx.Query(`MATCH (prev:Item {seq: $prev}) RETURN id(prev) AS pid`, map[string]any{"prev": int64(idx - 1)})
			if err != nil {
				return err
			}
			if len(res.Rows) != 1 {
				return fmt.Errorf("expected 1 prev node, got %d", len(res.Rows))
			}
			pid := uint64(res.Rows[0]["pid"].(int64))
			if _, err := tx.CreateEdge(pid, n.ID, "NEXT", CreateEdgeOptions{Properties: map[string]any{"step": int64(idx)}}); err != nil {
				return err
			}
		}
		return nil
	}

	setupIndex := func(t *testing.T, db *DB) {
		t.Helper()
		if err := db.CreateNodePropertyIndex("Item", "seq"); err != nil {
			t.Fatal(err)
		}
	}

	queryGraphState := func(t *testing.T, db *DB) ([][2]int64, [][3]int64) {
		t.Helper()
		nRes, err := db.Query(`MATCH (n:Item) RETURN id(n) AS nid, n.seq AS seq ORDER BY seq ASC`, nil)
		if err != nil {
			t.Fatal(err)
		}
		nodes := make([][2]int64, len(nRes.Rows))
		for i, row := range nRes.Rows {
			nodes[i] = [2]int64{row["nid"].(int64), row["seq"].(int64)}
		}
		eRes, err := db.Query(`MATCH (a:Item)-[e:NEXT]->(b:Item) RETURN id(e) AS eid, id(a) AS aid, id(b) AS bid ORDER BY eid ASC`, nil)
		if err != nil {
			t.Fatal(err)
		}
		edges := make([][3]int64, len(eRes.Rows))
		for i, row := range eRes.Rows {
			edges[i] = [3]int64{row["eid"].(int64), row["aid"].(int64), row["bid"].(int64)}
		}
		return nodes, edges
	}

	t.Run("injected_limit_fallback_and_restart", func(t *testing.T) {
		p1 := filepath.Join(t.TempDir(), "r1")
		p2 := filepath.Join(t.TempDir(), "r2")

		r1, err := Open(p1, OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		setupIndex(t, r1)
		if _, err := r1.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
			func(tx *Tx) error { return applyNodeAndEdge(tx, 0) },
			func(tx *Tx) error { return applyNodeAndEdge(tx, 1) },
			func(tx *Tx) error { return applyNodeAndEdge(tx, 2) },
		}); err != nil {
			t.Fatal(err)
		}
		wantNodes, wantEdges := queryGraphState(t, r1)
		if err := r1.Close(); err != nil {
			t.Fatal(err)
		}

		r2, err := Open(p2, OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		setupIndex(t, r2)
		_, err = r2.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
			func(tx *Tx) error { return applyNodeAndEdge(tx, 0) },
			func(tx *Tx) error {
				if err := applyNodeAndEdge(tx, 1); err != nil {
					return err
				}
				return fmt.Errorf("%w: injected limit", ErrResourceLimit)
			},
			func(tx *Tx) error { return applyNodeAndEdge(tx, 2) },
		})
		if !errors.Is(err, ErrOrderedUpdateRejected) {
			t.Fatalf("expected ErrOrderedUpdateRejected, got %v", err)
		}
		for i := 0; i < 3; i++ {
			if err := r2.Update(func(tx *Tx) error { return applyNodeAndEdge(tx, i) }); err != nil {
				t.Fatal(err)
			}
		}
		gotNodes, gotEdges := queryGraphState(t, r2)
		if !reflect.DeepEqual(gotNodes, wantNodes) || !reflect.DeepEqual(gotEdges, wantEdges) {
			t.Fatalf("mismatch before restart: got (%v, %v), want (%v, %v)", gotNodes, gotEdges, wantNodes, wantEdges)
		}
		if err := r2.Close(); err != nil {
			t.Fatal(err)
		}

		// Restart both replicas and verify indexed queries & IDs match.
		r1Reopened, err := Open(p1, OpenOptions{PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer r1Reopened.Close()
		r2Reopened, err := Open(p2, OpenOptions{PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer r2Reopened.Close()

		n1, e1 := queryGraphState(t, r1Reopened)
		n2, e2 := queryGraphState(t, r2Reopened)
		if !reflect.DeepEqual(n2, n1) || !reflect.DeepEqual(e2, e1) {
			t.Fatalf("mismatch after restart: got (%v, %v), want (%v, %v)", n2, e2, n1, e1)
		}
	})

	t.Run("real_work_budget_exhaustion_fallback", func(t *testing.T) {
		r1, err := Open(filepath.Join(t.TempDir(), "r1"), OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer r1.Close()
		r2, err := Open(filepath.Join(t.TempDir(), "r2"), OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer r2.Close()

		if _, err := r1.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
			func(tx *Tx) error { return applyNodeAndEdge(tx, 0) },
			func(tx *Tx) error { return applyNodeAndEdge(tx, 1) },
		}); err != nil {
			t.Fatal(err)
		}
		wantNodes, wantEdges := queryGraphState(t, r1)

		// Exhaust real query work budget in second callback after allocating nodes/edges.
		_, err = r2.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
			func(tx *Tx) error { return applyNodeAndEdge(tx, 0) },
			func(tx *Tx) error {
				if err := applyNodeAndEdge(tx, 1); err != nil {
					return err
				}
				_, qerr := tx.QueryContext(ctx, `MATCH (a:Item), (b:Item) RETURN a, b`, nil, QueryOptions{MaxWork: 1})
				return qerr
			},
		})
		if !errors.Is(err, ErrOrderedUpdateRejected) {
			t.Fatalf("expected ErrOrderedUpdateRejected from real work budget, got %v", err)
		}
		for i := 0; i < 2; i++ {
			if err := r2.Update(func(tx *Tx) error { return applyNodeAndEdge(tx, i) }); err != nil {
				t.Fatal(err)
			}
		}
		gotNodes, gotEdges := queryGraphState(t, r2)
		if !reflect.DeepEqual(gotNodes, wantNodes) || !reflect.DeepEqual(gotEdges, wantEdges) {
			t.Fatalf("real budget mismatch: got (%v, %v), want (%v, %v)", gotNodes, gotEdges, wantNodes, wantEdges)
		}
	})

	t.Run("all_items_rejected_non_stop_group_restores_ids", func(t *testing.T) {
		r1, err := Open(filepath.Join(t.TempDir(), "r1"), OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer r1.Close()

		results, err := r1.OrderedUpdateContext(ctx, []func(*Tx) error{
			func(tx *Tx) error {
				if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"seq": int64(99)}}); err != nil {
					return err
				}
				return fmt.Errorf("%w: item 0 rejected", ErrInvalidArgument)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if results[0].Outcome != OrderedUpdateRejected {
			t.Fatalf("expected item 0 rejected, got %+v", results[0])
		}
		if err := r1.Update(func(tx *Tx) error { return applyNodeAndEdge(tx, 0) }); err != nil {
			t.Fatal(err)
		}
		n1, _ := queryGraphState(t, r1)
		if len(n1) != 1 || n1[0][0] != 1 {
			t.Fatalf("expected node ID 1 after all-rejected group, got %v", n1)
		}
	})

	t.Run("reservation_block_boundary_rollback_restart", func(t *testing.T) {
		p1 := filepath.Join(t.TempDir(), "r1")
		db, err := Open(p1, OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		// Allocate > idReservationBlock (1024) nodes inside a group that then rejects.
		_, err = db.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
			func(tx *Tx) error {
				for i := 0; i < idReservationBlock+5; i++ {
					if _, err := tx.CreateNode(CreateNodeOptions{
						Labels:     []string{"Bulk"},
						Properties: map[string]any{"payload": strings.Repeat("x", 8)},
					}); err != nil {
						return err
					}
				}
				return fmt.Errorf("%w: reject after block crossing", ErrResourceLimit)
			},
		})
		if !errors.Is(err, ErrOrderedUpdateRejected) {
			t.Fatalf("expected ErrOrderedUpdateRejected, got %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(p1, OpenOptions{PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		var created Node
		if err := reopened.Update(func(tx *Tx) error {
			var err error
			created, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"After"}})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if created.ID != 1 {
			t.Fatalf("expected first node ID after rolled-back block crossing + restart to be 1, got %d", created.ID)
		}
	})
}
