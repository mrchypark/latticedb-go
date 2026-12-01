package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

func TestPageDBCommitReopenAndRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	var first, second uint64
	err = db.Update(func(tx *Tx) error {
		a, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}, Properties: map[string]any{"name": "a"}})
		if err != nil {
			return err
		}
		first = a.ID
		b, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		second = b.ID
		_, err = tx.CreateEdge(a.ID, b.ID, "KNOWS", CreateEdgeOptions{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if db.graph.Nodes.Len() != 0 || db.graph.Edges.Len() != 0 {
		t.Fatal("committed records remained resident")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sentinel := errors.New("rollback")
	err = db.Update(func(tx *Tx) error {
		if err := tx.SetProperty(first, "name", "discard"); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	err = db.View(func(tx *Tx) error {
		value, ok, err := tx.GetProperty(first, "name")
		if err != nil {
			return err
		}
		if !ok || value != "a" {
			t.Fatalf("property %v %v", value, ok)
		}
		node, err := tx.GetNode(second)
		if err != nil {
			return err
		}
		if node == nil {
			t.Fatal("second node missing")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Update(func(tx *Tx) error { return tx.DeleteNode(first) }); err != nil {
		t.Fatal(err)
	}
	nodes, err := db.graph.NodeCount()
	if err != nil || nodes != 1 {
		t.Fatalf("nodes %d %v", nodes, err)
	}
	edges, err := db.graph.EdgeCount()
	if err != nil || edges != 0 {
		t.Fatalf("edges %d %v", edges, err)
	}
}

func TestPageOpenRecoversWALSnapshotWithoutCheckpointForCreateModes(t *testing.T) {
	for _, create := range []bool{false, true} {
		t.Run(fmt.Sprintf("create=%v", create), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "native")
			files := store.DirectoryDatabaseFiles(path)
			if err := os.MkdirAll(files.Directory, 0o700); err != nil {
				t.Fatal(err)
			}
			graph := store.NewGraphState()
			if err := store.EnsureDatabaseID(graph); err != nil {
				t.Fatal(err)
			}
			graph.Nodes.Set(7, &store.NodeRecord{ID: 7, Labels: []string{"Recovered"}})
			if err := store.RewriteWALSnapshotFiles(files, graph, 8, 1, 4); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(files.WAL, files.WALBase); err != nil {
				t.Fatal(err)
			}
			db, err := Open(path, OpenOptions{PageStorage: true, Create: create})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.View(func(tx *Tx) error {
				node, err := tx.GetNode(7)
				if err != nil {
					return err
				}
				if node == nil {
					return errors.New("WAL-only snapshot node missing")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(files.State); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("WAL-only recovery created native checkpoint: %v", err)
			}
		})
	}
}

func TestPageVectorDimensionsEnablePersistAndBackupRestore(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "page-db")
	archive := filepath.Join(root, "archive")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archiveHeadPath := filepath.Join(archive, backupHeadFile)
	initialArchiveHead, err := os.ReadFile(archiveHeadPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2, VectorNamespaces: []VectorNamespace{{}}}); err == nil {
		t.Fatal("invalid vector namespace was accepted")
	}
	db, err = Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2})
	if err != nil {
		t.Fatal(err)
	}
	if db.vectorDimensions != 2 {
		t.Fatalf("enabled dimensions = %d, want 2", db.vectorDimensions)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	files := store.DirectoryDatabaseFiles(path)
	pagePath := files.State
	pages, err := pagestore.Open(pagePath, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	read, err := pages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	graph, catalog, err := (&store.PageGraph{Tx: read}).LoadGraph(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !catalog.ArchiveBasePending {
		t.Fatal("vector configuration did not leave a pending archive base")
	}
	backup, err := openBackupArchive(context.Background(), archive, files.State, catalog.DatabaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backup.publishBase(context.Background(), time.Now(), graph, catalog.NextNodeID, catalog.NextEdgeID, catalog.CommitID, backupSourceHistory{databaseID: catalog.DatabaseID, history: catalog.History}); err != nil {
		t.Fatal(err)
	}
	if err := backup.close(); err != nil {
		t.Fatal(err)
	}
	_ = read.Rollback()
	if err := pages.Close(); err != nil {
		t.Fatal(err)
	}
	// Model a crash after publishing the configuration base but before the
	// durable archive head anchor was advanced.
	if err := os.WriteFile(archiveHeadPath, initialArchiveHead, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	if db.vectorDimensions != 2 {
		t.Fatalf("reopened enabled dimensions = %d, want 2", db.vectorDimensions)
	}
	currentCatalog, err := db.graph.PageBase.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if currentCatalog.ArchiveBasePending {
		t.Fatal("public Open returned before clearing the published base marker")
	}
	currentHeadBytes, err := os.ReadFile(archiveHeadPath)
	if err != nil {
		t.Fatal(err)
	}
	var currentHead backupHead
	if err := json.Unmarshal(currentHeadBytes, &currentHead); err != nil {
		t.Fatal(err)
	}
	if currentHead.CommitID != currentCatalog.CommitID {
		t.Fatalf("public Open left archive head at commit %d; catalog is at %d", currentHead.CommitID, currentCatalog.CommitID)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "restored")
	if _, err := RestoreBackup(context.Background(), archive, destination, BackupRestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(destination, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if restored.vectorDimensions != 2 {
		t.Fatalf("restored dimensions = %d, want 2", restored.vectorDimensions)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 3}); err == nil {
		t.Fatal("reopen accepted conflicting vector dimensions")
	}

	defaultPath := filepath.Join(root, "default-dimensions")
	defaultDB, err := Open(defaultPath, OpenOptions{Create: true, PageStorage: true, EnableVector: true})
	if err != nil {
		t.Fatal(err)
	}
	if defaultDB.vectorDimensions != 128 {
		t.Fatalf("default dimensions = %d, want 128", defaultDB.vectorDimensions)
	}
	if err := defaultDB.Close(); err != nil {
		t.Fatal(err)
	}
	defaultDB, err = Open(defaultPath, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if defaultDB.vectorDimensions != 128 {
		t.Fatalf("reopened default dimensions = %d, want 128", defaultDB.vectorDimensions)
	}
	_ = defaultDB.Close()
}

func TestPageOpenVectorConfigurationDrainsInterruptedGroupedArchive(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "page-db")
	archive := filepath.Join(root, "archive")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	files := store.DirectoryDatabaseFiles(path)
	pages, err := pagestore.Open(files.State, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	read, err := pages.Begin(false)
	if err != nil {
		_ = pages.Close()
		t.Fatal(err)
	}
	_, catalog, err := (&store.PageGraph{Tx: read}).LoadGraph(context.Background())
	if err != nil {
		_ = read.Rollback()
		_ = pages.Close()
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		_ = pages.Close()
		t.Fatal(err)
	}
	write, err := pages.Begin(true)
	if err != nil {
		_ = pages.Close()
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	for _, id := range []uint64{1, 2} {
		graph := store.NewGraphState()
		graph.DatabaseID = catalog.DatabaseID
		graph.Nodes.Set(id, &store.NodeRecord{ID: id, Labels: []string{"Item"}})
		if _, _, err = page.PageCommit(context.Background(), graph, id+1, 1, id, store.GraphDelta{UpsertNodes: []uint64{id}}, true); err != nil {
			_ = write.Rollback()
			_ = pages.Close()
			t.Fatal(err)
		}
	}
	if err = page.MarkArchiveOutboxGroup(1, 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		_ = pages.Close()
		t.Fatal(err)
	}
	if err := pages.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		commitID uint64
		nodes    []uint64
		dim      uint16
	}{
		{commitID: 1, nodes: []uint64{1}, dim: 0},
		{commitID: 2, nodes: []uint64{1, 2}, dim: 0},
		{commitID: 3, nodes: []uint64{1, 2}, dim: 2},
	} {
		destination := filepath.Join(t.TempDir(), "restored")
		commitID := tc.commitID
		if restored, err := RestoreBackup(context.Background(), archive, destination, BackupRestoreOptions{CommitID: &commitID}); err != nil || restored.CommitID != commitID {
			t.Fatalf("restore commit %d = %+v, %v", commitID, restored, err)
		}
		restored, err := pagestore.Open(destination, pagestore.Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		restoredRead, err := restored.Begin(false)
		if err != nil {
			_ = restored.Close()
			t.Fatal(err)
		}
		restoredPage := &store.PageGraph{Tx: restoredRead}
		restoredCatalog, err := restoredPage.Catalog()
		if err != nil || restoredCatalog.VectorDimensions != tc.dim {
			t.Fatalf("restored commit %d catalog = %+v, %v", commitID, restoredCatalog, err)
		}
		for _, id := range tc.nodes {
			node, err := restoredPage.GetNode(id)
			if err != nil || node == nil {
				t.Fatalf("restored commit %d node %d = %#v, %v", commitID, id, node, err)
			}
		}
		if commitID == 1 {
			node, err := restoredPage.GetNode(2)
			if err != nil || node != nil {
				t.Fatalf("first grouped restore node 2 = %#v, %v", node, err)
			}
		}
		if err := restoredRead.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := restored.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPageVectorEnableRejectsExistingWrongLengthBeforePersisting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "page-db")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	pagePath := store.DirectoryDatabaseFiles(path).State
	pages, err := pagestore.Open(pagePath, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	write, err := pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	if err := page.PutNode(&store.NodeRecord{ID: 1, Properties: store.PropertiesFromMap(map[string]any{"embedding": []float32{1, 2, 3}})}); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := pages.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2}); err == nil {
		t.Fatal("invalid existing vector was accepted")
	}
	db, err = Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 3})
	if err != nil {
		t.Fatalf("failed open partially persisted dimension 2: %v", err)
	}
	if db.vectorDimensions != 3 {
		t.Fatalf("configured dimensions = %d, want 3", db.vectorDimensions)
	}
	_ = db.Close()
}

func TestPageVectorConfigurationHistoryDiffersForCopiedDatabase(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	db, err := Open(source, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	var histories [2][32]byte
	for i, dimensions := range []uint16{2, 3} {
		path := filepath.Join(root, fmt.Sprintf("copy-%d", dimensions))
		if err := copyClosedPageDatabase(source, path); err != nil {
			t.Fatal(err)
		}
		db, err := Open(path, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: dimensions})
		if err != nil {
			t.Fatalf("open copied DB with %d dimensions: %v", dimensions, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		pages, err := pagestore.Open(store.DirectoryDatabaseFiles(path).State, pagestore.Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		read, err := pages.Begin(false)
		if err != nil {
			_ = pages.Close()
			t.Fatal(err)
		}
		_, catalog, err := (&store.PageGraph{Tx: read}).LoadGraph(context.Background())
		rollbackErr := read.Rollback()
		closeErr := pages.Close()
		if err != nil {
			t.Fatal(err)
		}
		if rollbackErr != nil {
			t.Fatal(rollbackErr)
		}
		if closeErr != nil {
			t.Fatal(closeErr)
		}
		if catalog.VectorDimensions != dimensions || catalog.CommitID != 1 {
			t.Fatalf("copied DB catalog = dimensions %d, commit %d; want %d, 1", catalog.VectorDimensions, catalog.CommitID, dimensions)
		}
		histories[i] = catalog.History
	}
	if histories[0] == histories[1] {
		t.Fatal("different vector configuration transitions produced the same source history")
	}
}

func copyClosedPageDatabase(source, destination string) error {
	if err := os.MkdirAll(destination, 0o700); err != nil {
		return err
	}
	for _, suffix := range []string{"", ".layout"} {
		from := store.DirectoryDatabaseFiles(source).State + suffix
		data, err := os.ReadFile(from)
		if err != nil {
			return err
		}
		to := store.DirectoryDatabaseFiles(destination).State + suffix
		if err := os.WriteFile(to, data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// TestPageDBMemoryCheck is run by the Linux cgroup check with an explicit
// memory/swap ceiling. Normal unit runs skip the multi-gigabyte disk workload.
func TestPageDBMemoryCheck(t *testing.T) {
	if os.Getenv("LATTICEDB_PAGING_CHECK") != "1" {
		t.Skip("opt-in constrained-memory paging check")
	}
	path := filepath.Join(t.TempDir(), "large")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, ChangefeedMaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const small = 100000
	for first := 0; first < small; first += 256 {
		err = db.Update(func(tx *Tx) error {
			for n := first; n < min(first+256, small); n++ {
				node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Small"}, Properties: map[string]any{"n": int64(n), "payload": "a small independently indexed record"}})
				if err != nil {
					return err
				}
				if n != 0 {
					if _, err := tx.CreateEdge(node.ID-1, node.ID, "NEXT", CreateEdgeOptions{}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("small batch %d: %v", first, err)
		}
	}
	payload := bytes.Repeat([]byte("paged-data-"), 100000) // 1.1 MB per independent record.
	const large = 1024
	for n := 0; n < large; n++ {
		err = db.Update(func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Large"}, Properties: map[string]any{"payload": payload, "n": int64(n)}})
			return err
		})
		if err != nil {
			t.Fatalf("large record %d: %v", n, err)
		}
	}
	if db.graph.Nodes.Len() != 0 || db.graph.Edges.Len() != 0 {
		t.Fatal("resident record table")
	}
	t.Log("large DB writes complete; building persistent property index")
	if err := db.CreateNodePropertyIndex("Small", "n"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(store.DirectoryDatabaseFiles(path).State)
	if err != nil {
		// The file naming is supplied by the shared layout resolver.
		info, err = os.Stat(store.DirectoryDatabaseFiles(path).State + ".pages")
	}
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() < 1<<30 {
		t.Fatalf("DB too small for paging proof: %d", info.Size())
	}
	t.Logf("disk database bytes=%d", info.Size())
	archive := filepath.Join(t.TempDir(), "archive")
	db, err = Open(path, OpenOptions{PageStorage: true, ChangefeedMaxBytes: 1 << 20, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		ids, err := tx.FindNodesByLabelProperty("Small", "n", int64(99999), 1)
		if err != nil {
			return err
		}
		if len(ids) != 1 || ids[0] != 100000 {
			t.Fatalf("persisted index %v", ids)
		}
		for n := 1; n < small; n += 997 {
			node, err := tx.GetNode(uint64(n))
			if err != nil {
				return err
			}
			if node == nil {
				t.Fatalf("missing %d", n)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		if err := tx.SetProperty(50000, "n", int64(-1)); err != nil {
			return err
		}
		return tx.DeleteNode(50001)
	}); err != nil {
		t.Fatal(err)
	}
	nodes, err := db.graph.NodeCount()
	if err != nil || nodes != small+large-1 {
		t.Fatalf("count %d %v", nodes, err)
	}
	snapshot, err := db.BeginSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(t.TempDir(), "large-backup.ltdb")
	if err := snapshot.Backup(backup); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	t.Logf("heap after close=%d", memory.HeapAlloc)
	t.Log("restoring streamed checkpoint larger than RAM")
	restored, err := Open(backup, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	count, err := restored.graph.NodeCount()
	if err != nil || count != small+large-1 {
		t.Fatalf("restored count %d %v", count, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	t.Log("restoring incremental archive larger than RAM")
	destination := filepath.Join(t.TempDir(), "archive-restored.pages")
	if _, err := RestoreBackup(context.Background(), archive, destination, BackupRestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	restored, err = Open(destination, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.View(func(tx *Tx) error {
		ids, err := tx.FindNodesByLabelProperty("Small", "n", int64(-1), 1)
		if err != nil {
			return err
		}
		if len(ids) != 1 || ids[0] != 50000 {
			t.Fatalf("restored delta index %v", ids)
		}
		deleted, err := tx.GetNode(50001)
		if err != nil || deleted != nil {
			t.Fatalf("restored deleted node: %v, %v", deleted, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPageDBRecoversAfterProcessExit(t *testing.T) {
	if path := os.Getenv("LATTICEDB_PAGE_CRASH_CHILD"); path != "" {
		db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Committed"}})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		tx, err := db.Begin(false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Uncommitted"}}); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // Deliberately bypass transaction/database cleanup.
	}
	path := filepath.Join(t.TempDir(), "crash")
	command := exec.Command(os.Args[0], "-test.run=^TestPageDBRecoversAfterProcessExit$")
	command.Env = append(os.Environ(), "LATTICEDB_PAGE_CRASH_CHILD="+path)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("child: %v\n%s", err, output)
	}
	db, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	count, err := db.graph.NodeCount()
	if err != nil || count != 1 {
		t.Fatalf("recovered count %d %v", count, err)
	}
	if err := db.View(func(tx *Tx) error {
		node, err := tx.GetNode(1)
		if err != nil {
			return err
		}
		if node == nil {
			t.Fatal("durable commit missing")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
