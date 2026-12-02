package latticedb_test

import (
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestCreateThenMatchInOneUpdate(t *testing.T) {
	for _, withIndex := range []bool{false, true} {
		t.Run(map[bool]string{false: "scan", true: "property_index"}[withIndex], func(t *testing.T) {
			db, err := latticedb.Open(filepath.Join(t.TempDir(), "db"), latticedb.OpenOptions{Create: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			if withIndex {
				if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Update(func(tx *latticedb.Tx) error {
				if _, err := tx.Query(`CREATE (n:Item {key: "new", value: 1})`, nil); err != nil {
					return err
				}
				_, err := tx.Query(`MATCH (n:Item) WHERE n.key = "new" SET n.value = n.value + 1`, nil)
				return err
			}); err != nil {
				t.Fatal(err)
			}

			result, err := db.Query(`MATCH (n:Item) WHERE n.key = "new" RETURN n.value AS value`, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) {
				t.Fatalf("rows = %#v, want one value 2", result.Rows)
			}
		})
	}
}
