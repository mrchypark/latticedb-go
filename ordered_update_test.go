package latticedb

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestOrderedUpdatePublicResults(t *testing.T) {
	db, err := Open(t.TempDir(), OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rejected := errors.New("rejected")
	var id uint64
	results, err := db.OrderedUpdate([]func(*Tx) error{
		func(tx *Tx) error {
			n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}})
			id = n.ID
			return err
		},
		func(tx *Tx) error {
			if err := tx.SetProperty(id, "value", int64(9)); err != nil {
				return err
			}
			return rejected
		},
		nil,
		func(tx *Tx) error { return tx.SetProperty(id, "value", int64(2)) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 4 || results[0].Outcome != OrderedUpdateCommitted || !results[0].Evaluated || results[0].CommitID == 0 || results[1].Outcome != OrderedUpdateRejected || !results[1].Evaluated || results[1].CommitID != 0 || results[1].Err != rejected || results[2].Outcome != OrderedUpdateRejected || results[2].Evaluated || results[2].Err == nil || results[3].Outcome != OrderedUpdateCommitted || results[3].CommitID != results[0].CommitID+1 {
		t.Fatalf("results = %+v", results)
	}
}

func TestOrderedUpdateRejectsUnsupportedAndOverLimit(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	called := false
	results, err := db.OrderedUpdate([]func(*Tx) error{func(*Tx) error { called = true; return nil }})
	if !errors.Is(err, ErrUnsupportedOption) || called || len(results) != 1 || results[0].Outcome != OrderedUpdateUnsettled || results[0].Evaluated {
		t.Fatalf("results = %+v, error = %v, called = %v", results, err, called)
	}
	results, err = db.OrderedUpdate(make([]func(*Tx) error, MaxOrderedUpdateItems+1))
	if !errors.Is(err, ErrResourceLimit) || results != nil {
		t.Fatalf("results = %+v, error = %v", results, err)
	}
}

func TestOrderedUpdateCancellationUnsettlesResults(t *testing.T) {
	db, err := Open(t.TempDir(), OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	want := errors.New("rejected")
	results, err := db.OrderedUpdateContext(ctx, []func(*Tx) error{
		func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err },
		func(*Tx) error { return want },
		func(*Tx) error { cancel(); return nil },
		func(*Tx) error { t.Error("callback ran after cancellation"); return nil },
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, result := range results {
		if result.Outcome != OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("results = %+v", results)
		}
	}
	if !results[0].Evaluated || !results[1].Evaluated || !results[2].Evaluated || results[3].Evaluated || results[1].Err != want {
		t.Fatalf("results = %+v", results)
	}
}

func TestOrderedUpdateCommitFailureUnsettlesResults(t *testing.T) {
	db, err := Open(t.TempDir(), OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	snapshot, err := db.BeginSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	want := errors.New("rejected")
	results, err := db.OrderedUpdate([]func(*Tx) error{
		func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err },
		func(*Tx) error { return want },
		func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Large"}, Properties: map[string]Value{"payload": strings.Repeat("x", 2<<20)}})
			return err
		},
	})
	if !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("error = %v", err)
	}
	for _, result := range results {
		if !result.Evaluated || result.Outcome != OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("results = %+v", results)
		}
	}
	if results[1].Err != want {
		t.Fatalf("rejection cause = %v", results[1].Err)
	}
}

func TestOrderedUpdatePanicReleasesWriter(t *testing.T) {
	db, err := Open(t.TempDir(), OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	func() {
		defer func() {
			if recover() != "panic marker" {
				t.Error("callback panic not propagated")
			}
		}()
		_, _ = db.OrderedUpdate([]func(*Tx) error{
			func(tx *Tx) error {
				_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"RolledBack"}})
				return err
			},
			func(*Tx) error { panic("panic marker") },
		})
	}()
	query, err := db.Query(`MATCH (n:RolledBack) RETURN n`, nil)
	if err != nil || len(query.Rows) != 0 {
		t.Fatalf("rows after panic = %v, %v", query.Rows, err)
	}
	if err := db.Update(func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err }); err != nil {
		t.Fatalf("write after panic: %v", err)
	}
}
