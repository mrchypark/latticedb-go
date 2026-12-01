package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestPageVectorConfigurationHistoryBindsAllocatorFrame(t *testing.T) {
	const databaseID = "00000000000000000000000000000001"
	makeFrame := func(nextNodeID uint64) []byte {
		t.Helper()
		payload, err := encodeBinaryWALPayload(walPayload{
			Kind: "delta",
			Delta: &persistedDelta{
				DatabaseID: databaseID,
				CommitID:   7,
				NextNodeID: nextNodeID,
				NextEdgeID: 1,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		header, err := encodeWALHeader(databaseID, 7, payload)
		if err != nil {
			t.Fatal(err)
		}
		return append(header[:], payload...)
	}

	previous := sha256.Sum256([]byte("previous page history"))
	first := pageVectorConfigurationHistory(previous, 7, 0, 2, makeFrame(1))
	second := pageVectorConfigurationHistory(previous, 7, 0, 2, makeFrame(9))
	if first == second {
		t.Fatal("configuration history omitted allocator high-water marks from the commit frame")
	}
}

func TestPageCommitPreflightRejectsArchiveOversizedPayload(t *testing.T) {
	if _, err := encodeWALHeaderFields("00000000000000000000000000000001", 1, uint64(maxWALPayloadBytes+1), 0); err == nil {
		t.Fatal("page commit preflight accepted an archive-oversized payload")
	}
}

func TestPageCommitKeepsAllOutboxFramesUntilAcknowledged(t *testing.T) {
	db, err := pagestore.Open(filepath.Join(t.TempDir(), "pages"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const databaseID = "00000000000000000000000000000001"
	initial := sha256.Sum256([]byte(databaseID))
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &PageGraph{Tx: write}
	if err = page.PutCatalog(PageCatalog{DatabaseID: databaseID, NextNodeID: 1, NextEdgeID: 1, History: initial}); err == nil {
		err = write.Put("commit-history", pageID(0), initial[:])
	}
	if err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}

	write, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page = &PageGraph{Tx: write}
	for _, id := range []uint64{1, 2} {
		graph := NewGraphState()
		graph.DatabaseID = databaseID
		graph.Nodes.Set(id, &NodeRecord{ID: id})
		if _, _, err = page.PageCommit(context.Background(), graph, id+1, 1, id, GraphDelta{UpsertNodes: []uint64{id}}, true); err != nil {
			_ = write.Rollback()
			t.Fatal(err)
		}
	}
	if err = page.MarkArchiveOutboxGroup(1, 2); err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	if err = write.Commit(); err != nil {
		t.Fatal(err)
	}

	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{1, 2} {
		frame, getErr := read.Get("archive-outbox", pageID(id))
		if getErr != nil || frame == nil {
			t.Fatalf("outbox frame %d = %d bytes, %v", id, len(frame), getErr)
		}
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	write, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&PageGraph{Tx: write}).AcknowledgeArchiveOutbox(context.Background(), 1); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	read, err = db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	first, err := read.Get("archive-outbox", pageID(1))
	if err != nil || first != nil {
		t.Fatalf("acknowledged frame = %d bytes, %v", len(first), err)
	}
	second, err := read.Get("archive-outbox", pageID(2))
	if err != nil || second == nil {
		t.Fatalf("unacknowledged frame = %d bytes, %v", len(second), err)
	}
	group, err := read.Get(archiveOutboxGroupsBucket, pageID(1))
	if err != nil || len(group) != 9 || group[0] != archiveOutboxGroupVersion || binary.BigEndian.Uint64(group[1:]) != 2 {
		t.Fatalf("partially acknowledged group certificate = %x, %v", group, err)
	}
	if err = read.Rollback(); err != nil {
		t.Fatal(err)
	}

	write, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = (&PageGraph{Tx: write}).AcknowledgeArchiveOutbox(context.Background(), 2); err == nil {
		err = write.Commit()
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	read, err = db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	group, err = read.Get(archiveOutboxGroupsBucket, pageID(1))
	if err != nil || group != nil {
		t.Fatalf("fully acknowledged group certificate = %x, %v", group, err)
	}
}

func TestArchiveOutboxGroupMarkerRollsBackWithFrames(t *testing.T) {
	db, err := pagestore.Open(filepath.Join(t.TempDir(), "pages"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &PageGraph{Tx: write}
	if err = write.Put(archiveOutboxBucket, pageID(1), []byte("frame")); err == nil {
		err = page.MarkArchiveOutboxGroup(1, 2)
	}
	if err != nil {
		_ = write.Rollback()
		t.Fatal(err)
	}
	if err = write.Rollback(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	for _, bucket := range []string{archiveOutboxBucket, archiveOutboxGroupsBucket} {
		value, getErr := read.Get(bucket, pageID(1))
		if getErr != nil || value != nil {
			t.Fatalf("rolled-back %s value = %x, %v", bucket, value, getErr)
		}
	}
}
