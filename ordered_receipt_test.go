package latticedb_test

import (
	"errors"
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedUpdateConsumerReceiptsRejectDuplicate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	duplicate := errors.New("duplicate command")
	command := func(id string) func(*latticedb.Tx) error {
		return func(tx *latticedb.Tx) error {
			key := []byte("receipt/" + id)
			if _, found, err := tx.GetAppMetadata(key); err != nil {
				return err
			} else if found {
				return duplicate
			}
			if _, err := tx.Query(`CREATE (:Command {id: $id})`, map[string]any{"id": id}); err != nil {
				return err
			}
			return tx.PutAppMetadata(key, []byte("applied"))
		}
	}
	results, err := db.OrderedUpdate([]func(*latticedb.Tx) error{command("a"), command("a"), command("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 || results[0].Outcome != latticedb.OrderedUpdateCommitted || results[1].Outcome != latticedb.OrderedUpdateRejected || !errors.Is(results[1].Err, duplicate) || results[2].Outcome != latticedb.OrderedUpdateCommitted {
		t.Fatalf("results = %+v", results)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = latticedb.Open(path, latticedb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *latticedb.Tx) error {
		for _, id := range []string{"a", "b"} {
			value, found, err := tx.GetAppMetadata([]byte("receipt/" + id))
			if err != nil || !found || string(value) != "applied" {
				t.Fatalf("receipt %s = %q, %v, %v", id, value, found, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	result, err := db.Query(`MATCH (n:Command) RETURN count(n) AS count`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["count"] != int64(2) {
		t.Fatalf("commands = %+v, %v", result.Rows, err)
	}
}
