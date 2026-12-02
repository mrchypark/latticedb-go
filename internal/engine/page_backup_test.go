package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

type pageBackupFixture struct {
	db          *pagestore.DB
	pagePath    string
	sourcePath  string
	archivePath string
	databaseID  string
}

func newPageBackupFixture(t *testing.T) pageBackupFixture {
	t.Helper()
	root := t.TempDir()
	pagePath := filepath.Join(root, "source.pages")
	db, err := pagestore.Open(pagePath, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	graph := store.NewGraphState()
	if err := store.EnsureDatabaseID(graph); err != nil {
		t.Fatal(err)
	}
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	history := sha256.Sum256([]byte(graph.DatabaseID))
	catalog := store.PageCatalog{DatabaseID: graph.DatabaseID, NextNodeID: 1, NextEdgeID: 1, History: history}
	if err := page.PutCatalog(catalog); err != nil {
		t.Fatal(err)
	}
	if err := write.Put("commit-history", pageCommitKey(0), history[:]); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	return pageBackupFixture{
		db: db, pagePath: pagePath, sourcePath: filepath.Join(root, "source"),
		archivePath: filepath.Join(root, "archive"), databaseID: graph.DatabaseID,
	}
}

func (fixture pageBackupFixture) commitNode(t *testing.T, id, commitID uint64) {
	t.Helper()
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	graph := store.NewGraphState()
	graph.DatabaseID = fixture.databaseID
	graph.Nodes.Set(id, &store.NodeRecord{ID: id, Labels: []string{"Item"}})
	_, _, err = (&store.PageGraph{Tx: write}).PageCommit(context.Background(), graph, id+1, 1, commitID, store.GraphDelta{UpsertNodes: []uint64{id}}, true)
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (fixture pageBackupFixture) commitNodesInOneTransaction(t *testing.T, ids ...uint64) {
	t.Helper()
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		graph := store.NewGraphState()
		graph.DatabaseID = fixture.databaseID
		graph.Nodes.Set(id, &store.NodeRecord{ID: id, Labels: []string{"Item"}})
		if _, _, err = (&store.PageGraph{Tx: write}).PageCommit(context.Background(), graph, id+1, 1, id, store.GraphDelta{UpsertNodes: []uint64{id}}, true); err != nil {
			_ = write.Rollback()
			t.Fatal(err)
		}
	}
	if err = write.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (fixture pageBackupFixture) deleteOutboxFrames(t *testing.T, commitIDs ...uint64) {
	t.Helper()
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, commitID := range commitIDs {
		if err = write.Delete("archive-outbox", pageCommitKey(commitID)); err != nil {
			_ = write.Rollback()
			t.Fatal(err)
		}
	}
	if err = write.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (fixture pageBackupFixture) readGraph(t *testing.T) (*pagestore.Tx, *store.GraphState) {
	t.Helper()
	read, err := fixture.db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	graph, _, err := (&store.PageGraph{Tx: read}).LoadGraph(context.Background())
	if err != nil {
		_ = read.Rollback()
		t.Fatal(err)
	}
	return read, graph
}

func (fixture pageBackupFixture) setPendingDimensions(t *testing.T, dimensions uint16) {
	t.Helper()
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	catalog, err := page.Catalog()
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	catalog.VectorDimensions = dimensions
	catalog.ArchiveBasePending = true
	if err := page.PutCatalog(catalog); err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (fixture pageBackupFixture) commitVectorConfiguration(t *testing.T, commitID uint64, dimensions uint16) {
	t.Helper()
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	catalog, err := page.Catalog()
	if err == nil {
		graph := store.NewGraphState()
		graph.DatabaseID = fixture.databaseID
		_, err = page.PageCommitVectorConfiguration(context.Background(), graph, catalog.NextNodeID, catalog.NextEdgeID, commitID, dimensions)
	}
	if err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
}

func snapshotArchiveFiles(t *testing.T, directory string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		// Windows denies reads of the held lock; it is coordination state, not backup data.
		if entry.IsDir() || entry.Name() == backupLockFile {
			continue
		}
		data, err := os.ReadFile(filepath.Join(directory, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = data
	}
	return files
}

func assertArchiveFilesEqual(t *testing.T, before, after map[string][]byte) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("archive file count changed: before=%d after=%d", len(before), len(after))
	}
	for name, data := range before {
		if !bytes.Equal(data, after[name]) {
			t.Fatalf("archive file %q changed", name)
		}
	}
}

func pageOutboxCommitIDs(t *testing.T, db *DB) []uint64 {
	t.Helper()
	read, err := db.pages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var ids []uint64
	err = read.Scan(context.Background(), "archive-outbox", nil, nil, func(key, _ []byte) error {
		if len(key) != 8 {
			t.Fatalf("archive outbox key length = %d", len(key))
		}
		ids = append(ids, binary.BigEndian.Uint64(key))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func assertPageOutboxCommitIDs(t *testing.T, db *DB, want ...uint64) {
	t.Helper()
	got := pageOutboxCommitIDs(t, db)
	if len(got) != len(want) {
		t.Fatalf("outbox commits = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outbox commits = %v, want %v", got, want)
		}
	}
}

func TestPageBackupPublicConfigForkPreservesExistingArchive(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	archivePath := filepath.Join(root, "archive")
	db, err := Open(source, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archivePath})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	files := store.DirectoryDatabaseFiles(source)
	originalState, err := os.ReadFile(files.State)
	if err != nil {
		t.Fatal(err)
	}
	db, err = Open(source, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 2, BackupDirectory: archivePath})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archiveBefore := snapshotArchiveFiles(t, archivePath)
	if err := os.WriteFile(files.State, originalState, 0o600); err != nil {
		t.Fatal(err)
	}
	fork, err := Open(source, OpenOptions{PageStorage: true, EnableVector: true, VectorDimensions: 3, BackupDirectory: archivePath})
	if err == nil {
		_ = fork.Close()
		t.Fatal("accepted a same-database configuration fork with divergent vector dimensions")
	}
	assertArchiveFilesEqual(t, archiveBefore, snapshotArchiveFiles(t, archivePath))
	destination := filepath.Join(root, "restored")
	if _, err := RestoreBackup(context.Background(), archivePath, destination, BackupRestoreOptions{}); err != nil {
		t.Fatalf("rejected configuration fork damaged archived recovery points: %v", err)
	}
}

func TestPageBackupPrunesAcknowledgedOutboxOnNextCommitAfterReopen(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	archive := filepath.Join(root, "archive")
	opts := OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive}
	db, err := Open(source, opts)
	if err != nil {
		t.Fatal(err)
	}
	commit := func() {
		t.Helper()
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}

	commit() // Commit 1 publishes its archive frame after the page write.
	assertPageOutboxCommitIDs(t, db, 1)
	commit() // Commit 2 acknowledges and prunes commit 1 before adding its frame.
	assertPageOutboxCommitIDs(t, db, 2)
	commit()
	assertPageOutboxCommitIDs(t, db, 3)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	opts.Create = false
	db, err = Open(source, opts)
	if err != nil {
		t.Fatal(err)
	}
	// Opening validates and anchors the archive, but does not need a cleanup-only write.
	assertPageOutboxCommitIDs(t, db, 3)
	commit()
	assertPageOutboxCommitIDs(t, db, 4)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	restored := filepath.Join(root, "restored.pages")
	metadata, err := RestoreBackup(context.Background(), archive, restored, BackupRestoreOptions{})
	if err != nil || metadata.CommitID != 4 {
		t.Fatalf("restore = %+v, %v", metadata, err)
	}
	restoredPages, err := pagestore.Open(restored, pagestore.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer restoredPages.Close()
	read, err := restoredPages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	catalog, err := (&store.PageGraph{Tx: read}).Catalog()
	if err != nil || catalog.CommitID != 4 || catalog.Nodes != 4 {
		t.Fatalf("restored catalog = %+v, %v", catalog, err)
	}
}

func TestPageBackupRejectsConflictingSameCommitBaseWithoutChangingArchive(t *testing.T) {
	fixture := newPageBackupFixture(t)
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(context.Background(), time.Unix(300, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.setPendingDimensions(t, 2)
	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	before := snapshotArchiveFiles(t, fixture.archivePath)
	if _, err := archive.capturePage(context.Background(), time.Unix(301, 0), graph, 1, 1, 0); err == nil {
		t.Fatal("accepted a conflicting page base at an occupied commit")
	}
	after := snapshotArchiveFiles(t, fixture.archivePath)
	assertArchiveFilesEqual(t, before, after)
}

func prepareInterruptedPendingBase(t *testing.T, fixture pageBackupFixture) ([]byte, string) {
	t.Helper()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(context.Background(), time.Unix(400, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	oldHead, err := os.ReadFile(filepath.Join(fixture.archivePath, backupHeadFile))
	if err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNode(t, 1, 1)
	fixture.setPendingDimensions(t, 2)
	read, graph = fixture.readGraph(t)
	page := graph.PageBase
	catalog, err := page.Catalog()
	if err != nil {
		_ = read.Rollback()
		t.Fatal(err)
	}
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		_ = read.Rollback()
		t.Fatal(err)
	}
	metadata, err := archive.publishBase(context.Background(), time.Unix(401, 0), graph, catalog.NextNodeID, catalog.NextEdgeID, catalog.CommitID, backupSourceHistory{databaseID: catalog.DatabaseID, history: catalog.History})
	closeErr := archive.close()
	rollbackErr := read.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	entries, err := readArchiveEntries(context.Background(), fixture.archivePath, fixture.databaseID, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.metadata.CommitID == metadata.CommitID && entry.metadata.CapturedAt == metadata.CapturedAt {
			return oldHead, entry.path
		}
	}
	t.Fatalf("published pending base at commit %d not found", metadata.CommitID)
	return nil, ""
}

func TestPageBackupRepairsPendingBaseAnchorAfterCrash(t *testing.T) {
	for _, crashState := range []string{"stale", "missing"} {
		t.Run(crashState, func(t *testing.T) {
			fixture := newPageBackupFixture(t)
			oldHead, newBasePath := prepareInterruptedPendingBase(t, fixture)
			anchorPath := filepath.Join(fixture.archivePath, backupHeadFile)
			if crashState == "stale" {
				if err := os.WriteFile(anchorPath, oldHead, 0o600); err != nil {
					t.Fatal(err)
				}
			} else if err := os.Remove(anchorPath); err != nil {
				t.Fatal(err)
			}

			read, graph := fixture.readGraph(t)
			defer read.Rollback()
			archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.close()
			metadata, err := archive.capturePage(context.Background(), time.Unix(402, 0), graph, 2, 2, 1)
			if err != nil || metadata.CommitID != 1 {
				t.Fatalf("pending-base resume = %+v, %v", metadata, err)
			}
			data, err := os.ReadFile(anchorPath)
			if err != nil {
				t.Fatal(err)
			}
			var anchor backupHead
			if err := json.Unmarshal(data, &anchor); err != nil || anchor.Entry != filepath.Base(newBasePath) || anchor.CommitID != 1 {
				t.Fatalf("repaired anchor = %+v, %v", anchor, err)
			}
			if !archive.ready {
				t.Fatal("archive was not marked ready after anchor repair")
			}
			if err := os.Remove(newBasePath); err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(t.TempDir(), "must-not-fall-back")
			if _, err := RestoreBackup(context.Background(), fixture.archivePath, destination, BackupRestoreOptions{}); err == nil {
				t.Fatal("restore fell back to an older checkpoint after repaired base was lost")
			}
		})
	}
}

func TestPageBackupAnchorFailureKeepsPendingArchiveUnready(t *testing.T) {
	fixture := newPageBackupFixture(t)
	prepareInterruptedPendingBase(t, fixture)
	read, graph := fixture.readGraph(t)
	defer read.Rollback()
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	anchorPath := filepath.Join(fixture.archivePath, backupHeadFile)
	if err := os.Remove(anchorPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(anchorPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(context.Background(), time.Unix(402, 0), graph, 2, 2, 1); err == nil {
		t.Fatal("capture succeeded when head anchoring failed")
	}
	if archive.ready {
		t.Fatal("archive marked ready after head anchoring failed")
	}
	catalog, err := graph.PageBase.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if !catalog.ArchiveBasePending {
		t.Fatal("failed anchoring cleared the pending-base catalog marker")
	}
}

func TestPageBackupResumesOutboxAndRepairsEntryBeforeHeadCrash(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	base, err := archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0)
	if err != nil || base.CommitID != 0 {
		t.Fatalf("base capture = %+v, %v", base, err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNode(t, 1, 1)
	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	first, err := archive.capturePage(ctx, time.Unix(101, 0), graph, 2, 1, 1)
	if err != nil || first.CommitID != 1 || !archive.hasHeadSourceHistory {
		t.Fatalf("outbox resume = %+v, %v", first, err)
	}
	oldHead, err := os.ReadFile(filepath.Join(fixture.archivePath, backupHeadFile))
	if err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNode(t, 2, 2)
	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	page := graph.PageBase
	frame, err := pageOutboxFrame(page, 2)
	if err != nil || frame == nil {
		t.Fatalf("commit 2 outbox = %d bytes, %v", len(frame), err)
	}
	catalog, err := page.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	stage, err := os.CreateTemp(fixture.archivePath, ".test-page-frame-*")
	if err != nil {
		t.Fatal(err)
	}
	stagePath := stage.Name()
	if _, err := stage.Write(frame); err != nil {
		t.Fatal(err)
	}
	if err := stage.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(stagePath)
	identity := backupSourceHistory{databaseID: catalog.DatabaseID, history: catalog.History}
	metadata := BackupMetadata{CommitID: 2, CapturedAt: time.Unix(102, 0)}
	if _, err := publishStagedSegment(context.Background(), fixture.archivePath, stagePath, 2, metadata, archive.headDigest, identity); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fixture.archivePath, backupHeadFile), oldHead, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	resumed, err := archive.capturePage(ctx, time.Unix(103, 0), graph, 3, 1, 2)
	if err != nil || resumed.CommitID != 2 {
		t.Fatalf("head repair = %+v, %v", resumed, err)
	}
	var head backupHead
	data, err := os.ReadFile(filepath.Join(fixture.archivePath, backupHeadFile))
	if err != nil || json.Unmarshal(data, &head) != nil || head.CommitID != 2 {
		t.Fatalf("repaired head = %s, %v", data, err)
	}
	limitedDestination := filepath.Join(t.TempDir(), "limited.pages")
	if _, err := RestoreBackup(ctx, fixture.archivePath, limitedDestination, BackupRestoreOptions{MaxDatabaseSnapshotBytes: 1}); err == nil {
		t.Fatal("page backup restore ignored the explicit input byte limit")
	}
	for _, suffix := range []string{".pages", ".pages.layout"} {
		occupied := filepath.Join(t.TempDir(), "occupied")
		if err := os.WriteFile(occupied+suffix, []byte("preserve"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := RestoreBackup(ctx, fixture.archivePath, occupied, BackupRestoreOptions{}); err == nil {
			t.Fatalf("restore accepted existing sidecar %s", suffix)
		}
		data, err := os.ReadFile(occupied + suffix)
		if err != nil || string(data) != "preserve" {
			t.Fatalf("sidecar changed: %q, %v", data, err)
		}
		if _, err := os.Stat(occupied); !os.IsNotExist(err) {
			t.Fatalf("destination published: %v", err)
		}
	}
	destination := filepath.Join(t.TempDir(), "restored.pages")
	if restored, err := RestoreBackup(ctx, fixture.archivePath, destination, BackupRestoreOptions{}); err != nil || restored.CommitID != 2 {
		t.Fatalf("page restore = %+v, %v", restored, err)
	}
	entries, err := readArchiveEntries(ctx, fixture.archivePath, fixture.databaseID, true)
	if err != nil {
		t.Fatal(err)
	}
	var selectedHistory [sha256.Size]byte
	for _, entry := range entries {
		if entry.metadata.CommitID == 2 {
			selectedHistory = entry.sourceHistory
			break
		}
	}
	if selectedHistory == ([sha256.Size]byte{}) {
		t.Fatal("selected page archive entry has no source history proof")
	}
	pageDB, err := pagestore.Open(destination, pagestore.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	pageTx, err := pageDB.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	restoredCatalog, err := (&store.PageGraph{Tx: pageTx}).Catalog()
	if err != nil || restoredCatalog.CommitID != 2 || restoredCatalog.History != selectedHistory {
		t.Fatalf("restored page catalog = %+v, %v", restoredCatalog, err)
	}
	if err := pageTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := pageDB.Close(); err != nil {
		t.Fatal(err)
	}
	_ = read.Rollback()
}

func TestPageBackupPublishesOrderedOutboxFramesFromOnePhysicalCommit(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNodesInOneTransaction(t, 1, 2)
	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	metadata, err := archive.capturePage(ctx, time.Unix(101, 0), graph, 3, 1, 2)
	if err != nil || metadata.CommitID != 2 || archive.head.CommitID != 2 {
		t.Fatalf("ordered outbox capture = %+v, head=%+v, %v", metadata, archive.head, err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}
	entries, err := readArchiveEntries(ctx, fixture.archivePath, fixture.databaseID, true)
	if err != nil {
		t.Fatal(err)
	}
	segments := map[uint64]bool{}
	for _, entry := range entries {
		if entry.segment {
			segments[entry.metadata.CommitID] = true
		}
	}
	if !segments[1] || !segments[2] {
		t.Fatalf("archive segments = %#v, want commits 1 and 2", segments)
	}
	destination := filepath.Join(t.TempDir(), "restored.pages")
	if restored, err := RestoreBackup(ctx, fixture.archivePath, destination, BackupRestoreOptions{}); err != nil || restored.CommitID != 2 {
		t.Fatalf("restore = %+v, %v", restored, err)
	}
	restored, err := pagestore.Open(destination, pagestore.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	restoredRead, err := restored.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredRead.Rollback()
	for _, id := range []uint64{1, 2} {
		node, getErr := (&store.PageGraph{Tx: restoredRead}).GetNode(id)
		if getErr != nil || node == nil {
			t.Fatalf("restored node %d = %#v, %v", id, node, getErr)
		}
	}
}

func TestPageOutboxRangeChecksCancellationPerFrame(t *testing.T) {
	fixture := newPageBackupFixture(t)
	fixture.commitNodesInOneTransaction(t, 1, 2)
	read, graph := fixture.readGraph(t)
	defer read.Rollback()
	catalog, err := graph.PageBase.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	initialHistory, err := pageCommitHistory(graph.PageBase, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx := &cancelAfterQueryChecks{remaining: 1, done: make(chan struct{})}
	complete, err := validatePageOutboxRange(ctx, graph.PageBase, 1, 2, initialHistory, catalog.History)
	if complete || !errors.Is(err, context.Canceled) {
		t.Fatalf("outbox range = complete:%t err:%v", complete, err)
	}
	if ctx.checks != 2 {
		t.Fatalf("context checks = %d, want 2", ctx.checks)
	}
}

func TestPageBackupOutboxGapDoesNotPublishBase(t *testing.T) {
	for _, tc := range []struct {
		name    string
		missing []uint64
	}{
		{name: "missing first", missing: []uint64{1}},
		{name: "missing middle", missing: []uint64{2}},
		{name: "missing last", missing: []uint64{3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newPageBackupFixture(t)
			ctx := context.Background()
			read, graph := fixture.readGraph(t)
			archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
				t.Fatal(err)
			}
			if err = archive.close(); err != nil {
				t.Fatal(err)
			}
			if err = read.Rollback(); err != nil {
				t.Fatal(err)
			}

			fixture.commitNodesInOneTransaction(t, 1, 2, 3)
			fixture.deleteOutboxFrames(t, tc.missing...)
			read, graph = fixture.readGraph(t)
			defer read.Rollback()
			archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.close()
			before := snapshotArchiveFiles(t, fixture.archivePath)
			if _, err = archive.capturePage(ctx, time.Unix(101, 0), graph, 4, 1, 3); !errors.Is(err, errPageOutboxGap) {
				t.Fatalf("capture error = %v, want outbox gap", err)
			}
			assertArchiveFilesEqual(t, before, snapshotArchiveFiles(t, fixture.archivePath))
		})
	}
}

func TestPageBackupAllMissingOutboxFramesPublishesLegacyBase(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNodesInOneTransaction(t, 1, 2, 3)
	fixture.deleteOutboxFrames(t, 1, 2, 3)
	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	metadata, err := archive.capturePage(ctx, time.Unix(101, 0), graph, 4, 1, 3)
	if err != nil || metadata.CommitID != 3 || archive.head.CommitID != 3 {
		t.Fatalf("legacy base = %+v, head=%+v, %v", metadata, archive.head, err)
	}
	entries, err := readArchiveEntries(ctx, fixture.archivePath, fixture.databaseID, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.segment && entry.metadata.CommitID == 3 {
			t.Fatal("legacy all-missing fallback published a segment")
		}
	}
}

func TestPageBackupAllMissingGroupedOutboxFramesRejectsFallback(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNodesInOneTransaction(t, 1, 2)
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&store.PageGraph{Tx: write}).MarkArchiveOutboxGroup(1, 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	fixture.deleteOutboxFrames(t, 1, 2)
	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	before := snapshotArchiveFiles(t, fixture.archivePath)
	if _, err = archive.capturePage(ctx, time.Unix(101, 0), graph, 3, 1, 2); !errors.Is(err, errPageOutboxGap) {
		t.Fatalf("certified all-missing capture error = %v", err)
	}
	assertArchiveFilesEqual(t, before, snapshotArchiveFiles(t, fixture.archivePath))
}

func TestPageOutboxRangeRejectsMalformedAndSpanningCertificates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		marker  func(*pagestore.Tx) error
		missing []uint64
		first   uint64
		last    uint64
	}{
		{
			name: "malformed",
			marker: func(tx *pagestore.Tx) error {
				return tx.Put("archive-outbox-groups", pageCommitKey(1), []byte{0})
			},
			missing: []uint64{1, 2},
			first:   1, last: 2,
		},
		{
			name: "spans archive head beyond last",
			marker: func(tx *pagestore.Tx) error {
				return (&store.PageGraph{Tx: tx}).MarkArchiveOutboxGroup(1, 3)
			},
			missing: []uint64{2},
			first:   2, last: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newPageBackupFixture(t)
			fixture.commitNodesInOneTransaction(t, 1, 2)
			write, err := fixture.db.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			if err = tc.marker(write); err == nil {
				err = write.Commit()
			}
			if err != nil {
				_ = write.Rollback()
				t.Fatal(err)
			}
			fixture.deleteOutboxFrames(t, tc.missing...)
			read, graph := fixture.readGraph(t)
			defer read.Rollback()
			want, err := pageCommitHistory(graph.PageBase, tc.last)
			if err != nil {
				t.Fatal(err)
			}
			complete, err := validatePageOutboxRange(context.Background(), graph.PageBase, tc.first, tc.last, [sha256.Size]byte{}, want)
			if complete || err == nil {
				t.Fatalf("range complete=%t error=%v, want certificate rejection", complete, err)
			}
		})
	}
}

func TestPageBackupPartialGroupArchiveMissingRemainderRejectsFallback(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}
	fixture.commitNodesInOneTransaction(t, 1, 2)
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&store.PageGraph{Tx: write}).MarkArchiveOutboxGroup(1, 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}

	read, graph = fixture.readGraph(t)
	frame, err := pageOutboxFrame(graph.PageBase, 1)
	if err != nil || frame == nil {
		t.Fatalf("first group frame = %x, %v", frame, err)
	}
	history, err := pageCommitHistory(graph.PageBase, 1)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := graph.PageBase.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err = archive.publishPageSegment(ctx, time.Unix(101, 0), 1, frame, backupSourceHistory{databaseID: fixture.databaseID, history: history}); err != nil {
		t.Fatal(err)
	}
	write, err = fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&store.PageGraph{Tx: write}).AcknowledgeArchiveOutbox(ctx, 1); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	fixture.deleteOutboxFrames(t, 2)
	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	before := snapshotArchiveFiles(t, fixture.archivePath)
	if _, err = archive.capturePage(ctx, time.Unix(102, 0), graph, 3, 1, catalog.CommitID); !errors.Is(err, errPageOutboxGap) {
		t.Fatalf("partial archive missing remainder error = %v", err)
	}
	assertArchiveFilesEqual(t, before, snapshotArchiveFiles(t, fixture.archivePath))
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
}

func TestPageBackupPendingVectorBaseDrainsGroupedIntermediates(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNodesInOneTransaction(t, 1, 2)
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&store.PageGraph{Tx: write}).MarkArchiveOutboxGroup(1, 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	fixture.commitVectorConfiguration(t, 3, 2)

	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	metadata, err := archive.capturePage(ctx, time.Unix(101, 0), graph, 3, 1, 3)
	if err != nil || metadata.CommitID != 3 || archive.head.CommitID != 3 {
		t.Fatalf("pending vector capture = %+v, head=%+v, %v", metadata, archive.head, err)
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
		if restored, err := RestoreBackup(ctx, fixture.archivePath, destination, BackupRestoreOptions{CommitID: &commitID}); err != nil || restored.CommitID != commitID {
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
		page := &store.PageGraph{Tx: restoredRead}
		catalog, err := page.Catalog()
		if err != nil || catalog.VectorDimensions != tc.dim {
			t.Fatalf("restored commit %d catalog = %+v, %v", commitID, catalog, err)
		}
		for _, id := range tc.nodes {
			node, err := page.GetNode(id)
			if err != nil || node == nil {
				t.Fatalf("restored commit %d node %d = %#v, %v", commitID, id, node, err)
			}
		}
		if commitID == 1 {
			node, err := page.GetNode(2)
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

func TestPageBackupPendingVectorBaseRejectsMissingGroupedFramesThenRecovers(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = archive.capturePage(ctx, time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err = archive.close(); err != nil {
		t.Fatal(err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}
	fixture.commitNodesInOneTransaction(t, 1, 2)
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&store.PageGraph{Tx: write}).MarkArchiveOutboxGroup(1, 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	fixture.commitVectorConfiguration(t, 3, 2)

	read, graph = fixture.readGraph(t)
	frames := make(map[uint64][]byte, 2)
	for _, commitID := range []uint64{1, 2} {
		frame, err := pageOutboxFrame(graph.PageBase, commitID)
		if err != nil || frame == nil {
			t.Fatalf("group frame %d = %x, %v", commitID, frame, err)
		}
		frames[commitID] = frame
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}
	fixture.deleteOutboxFrames(t, 1, 2)

	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(ctx, fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	before := snapshotArchiveFiles(t, fixture.archivePath)
	if _, err = archive.capturePage(ctx, time.Unix(101, 0), graph, 3, 1, 3); !errors.Is(err, errPageOutboxGap) {
		t.Fatalf("missing grouped frames capture error = %v", err)
	}
	if archive.head.CommitID != 0 {
		t.Fatalf("missing grouped frames advanced archive to %d", archive.head.CommitID)
	}
	assertArchiveFilesEqual(t, before, snapshotArchiveFiles(t, fixture.archivePath))
	catalog, err := graph.PageBase.Catalog()
	if err != nil || !catalog.ArchiveBasePending {
		t.Fatalf("missing grouped frames catalog = %+v, %v", catalog, err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	write, err = fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	for commitID, frame := range frames {
		if err = write.Put("archive-outbox", pageCommitKey(commitID), frame); err != nil {
			break
		}
	}
	if err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	if _, err = archive.capturePage(ctx, time.Unix(102, 0), graph, 3, 1, 3); err != nil {
		t.Fatalf("recovered grouped frames capture = %v", err)
	}
	if archive.head.CommitID != 3 {
		t.Fatalf("recovered grouped frames head = %d, want 3", archive.head.CommitID)
	}
}

func TestPageBackupRestoreRejectsMismatchedSourceHistoryBeforePublish(t *testing.T) {
	fixture := newPageBackupFixture(t)
	ctx := context.Background()
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(ctx, time.Unix(200, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	fixture.commitNode(t, 1, 1)
	read, graph = fixture.readGraph(t)
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(ctx, time.Unix(201, 0), graph, 2, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}

	entries, err := readArchiveEntries(ctx, fixture.archivePath, fixture.databaseID, true)
	if err != nil {
		t.Fatal(err)
	}
	var selected backupEntry
	for _, entry := range entries {
		if entry.metadata.CommitID == 1 {
			selected = entry
			break
		}
	}
	if selected.path == "" || !selected.hasSourceHistory {
		t.Fatal("selected page archive entry has no source history proof")
	}
	proofPath := sourceHistoryProofPath(fixture.archivePath, filepath.Base(selected.path))
	proofData, err := os.ReadFile(proofPath)
	if err != nil {
		t.Fatal(err)
	}
	var proof backupSourceHistoryProof
	if err := json.Unmarshal(proofData, &proof); err != nil {
		t.Fatal(err)
	}
	wrongHistory := sha256.Sum256([]byte("different restored ancestry"))
	proof.History = hex.EncodeToString(wrongHistory[:])
	proofData, err = json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(proofPath, proofData, 0o600); err != nil {
		t.Fatal(err)
	}

	destination := filepath.Join(t.TempDir(), "must-not-publish.pages")
	if _, err := RestoreBackup(ctx, fixture.archivePath, destination, BackupRestoreOptions{}); err == nil {
		t.Fatal("page backup restore accepted a mismatched source history proof")
	}
	if _, err := os.Lstat(destination); !os.IsNotExist(err) {
		t.Fatalf("failed page restore published destination: stat error = %v", err)
	}
}

func TestPageBackupRejectsEqualCommitWithDivergentHistory(t *testing.T) {
	fixture := newPageBackupFixture(t)
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(context.Background(), time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}
	write, err := fixture.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	catalog, err := page.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	catalog.History = sha256.Sum256([]byte("same state, different ancestry"))
	catalog.ArchiveBasePending = true
	if err := page.PutCatalog(catalog); err != nil {
		t.Fatal(err)
	}
	if err := write.Put("commit-history", pageCommitKey(0), catalog.History[:]); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}

	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	if _, err := archive.capturePage(context.Background(), time.Unix(101, 0), graph, 1, 1, 0); err == nil {
		t.Fatal("accepted the same database and commit with divergent page ancestry")
	}
}

func TestPageBackupRejectsCorruptHeadBaseOnReopen(t *testing.T) {
	fixture := newPageBackupFixture(t)
	read, graph := fixture.readGraph(t)
	archive, err := openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.capturePage(context.Background(), time.Unix(100, 0), graph, 1, 1, 0); err != nil {
		t.Fatal(err)
	}
	basePath := archive.headPath
	if err := archive.close(); err != nil {
		t.Fatal(err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(basePath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	var changed [1]byte
	if _, err := file.ReadAt(changed[:], info.Size()-1); err != nil {
		t.Fatal(err)
	}
	changed[0] ^= 0xff
	if _, err := file.WriteAt(changed[:], info.Size()-1); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	read, graph = fixture.readGraph(t)
	defer read.Rollback()
	archive, err = openBackupArchive(context.Background(), fixture.archivePath, fixture.sourcePath, fixture.databaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.close()
	if _, err := archive.capturePage(context.Background(), time.Unix(101, 0), graph, 1, 1, 0); err == nil {
		t.Fatal("accepted a corrupted checkpoint at the page archive head")
	}
}
