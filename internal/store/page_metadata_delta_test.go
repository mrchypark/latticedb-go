package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func metadataTestFrame(t *testing.T, delta persistedDelta) []byte {
	t.Helper()
	value := walPayload{Kind: "delta", Delta: &delta}
	payload, err := encodeBinaryWALPayload(value)
	if err != nil {
		t.Fatal(err)
	}
	version := uint16(walVersion)
	if walPayloadRequiresFeatureMarker(value) {
		version = constrainedWALVersion
	}
	header, err := encodeWALHeaderVersion(delta.DatabaseID, delta.CommitID, payload, version)
	if err != nil {
		t.Fatal(err)
	}
	return append(header[:], payload...)
}

func TestPageMetadataDeltaMatchesOwnedWALAndRetainsOwnership(t *testing.T) {
	graph := NewGraphState()
	graph.DatabaseID = "00000000000000000000000000000001"
	for _, count := range []int{0, 4, 2304} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			changes := GraphDelta{}
			for i := count; i > 0; i-- {
				changes.AppMetadata = append(changes.AppMetadata, AppMetadataChange{Key: []byte(fmt.Sprintf("\xff\x00key/%05d", i)), Delete: i%2 == 0, Value: []byte{}})
			}
			if count > 0 {
				changes.AppMetadata[0].Value = nil
				changes.AppMetadata[1].Value = []byte("payload")
			}
			owned, err := buildPersistedDelta(graph, 1, 1, 1, changes)
			if err != nil {
				t.Fatal(err)
			}
			borrowed, err := buildPersistedPageDelta(graph, 1, 1, 1, changes)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(metadataTestFrame(t, owned), metadataTestFrame(t, borrowed)) {
				t.Fatal("page delta changed WAL frame bytes")
			}
			frozen := metadataTestFrame(t, owned)
			for _, change := range changes.AppMetadata {
				clear(change.Key)
				clear(change.Value)
			}
			if !bytes.Equal(frozen, metadataTestFrame(t, owned)) {
				t.Fatal("general WAL delta lost owned bytes")
			}
		})
	}
	for _, changes := range [][]AppMetadataChange{
		{{Key: []byte("duplicate")}, {Key: []byte("other")}, {Key: []byte("duplicate")}},
		{{Key: nil}}, {{Key: make([]byte, maxAppMetadataKeyBytes+1)}},
	} {
		if _, err := buildPersistedPageDelta(graph, 1, 1, 1, GraphDelta{AppMetadata: changes}); err == nil {
			t.Fatal("page delta accepted invalid metadata")
		}
		if _, err := buildPersistedDelta(graph, 1, 1, 1, GraphDelta{AppMetadata: changes}); err == nil {
			t.Fatal("owned delta accepted invalid metadata")
		}
	}
}

func TestPageMetadataCommitFrameAndOutboxOwnInputBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pages")
	db, err := pagestore.Open(path, pagestore.Options{PageSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	graph := NewGraphState()
	graph.DatabaseID = "00000000000000000000000000000001"
	initial := sha256.Sum256([]byte(graph.DatabaseID))
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &PageGraph{Tx: write}
	if err = page.PutCatalog(PageCatalog{DatabaseID: graph.DatabaseID, NextNodeID: 1, NextEdgeID: 1, History: initial}); err != nil {
		t.Fatal(err)
	}
	changes := GraphDelta{AppMetadata: []AppMetadataChange{{Key: []byte("z"), Value: []byte("last")}, {Key: []byte("a"), Value: []byte("first")}}}
	owned, err := buildPersistedDelta(graph, 1, 1, 1, changes)
	if err != nil {
		t.Fatal(err)
	}
	wantFrame := metadataTestFrame(t, owned)
	catalog, frame, err := page.PageCommit(context.Background(), graph, 1, 1, 1, changes, true)
	if err != nil {
		t.Fatal(err)
	}
	if string(changes.AppMetadata[0].Key) != "z" {
		t.Fatal("page builder reordered input")
	}
	for _, entry := range changes.AppMetadata {
		clear(entry.Key)
		clear(entry.Value)
	}
	slices.Reverse(changes.AppMetadata)
	if !bytes.Equal(frame, wantFrame) {
		t.Fatal("returned frame borrows input bytes")
	}
	expected := sha256.New()
	expected.Write(initial[:])
	expected.Write(wantFrame)
	if !bytes.Equal(catalog.History[:], expected.Sum(nil)) {
		t.Fatal("history differs from original frame")
	}
	if err = write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	outbox, err := read.Get(archiveOutboxBucket, pageID(1))
	if err != nil || !bytes.Equal(outbox, wantFrame) {
		t.Fatalf("reopened outbox differs: %v", err)
	}
	digest := sha256.Sum256([]byte("a"))
	data, err := read.Get(pageMetadataBucket, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	key, value, err := (&PageGraph{Tx: read}).decodeMetadata(digest[:], data)
	if err != nil || string(key) != "a" || string(value) != "first" {
		t.Fatalf("reopened metadata changed: %q %q %v", key, value, err)
	}
}
