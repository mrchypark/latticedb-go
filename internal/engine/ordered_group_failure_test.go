package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOrderedPageRunnerArchiveCaptureFailureFencesAndRecovers(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "source")
	db, err := Open(path, OpenOptions{
		Create:          true,
		PageStorage:     true,
		BackupDirectory: filepath.Join(root, "archive"),
	})
	if err != nil {
		t.Fatal(err)
	}
	invalidDirectory := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(invalidDirectory, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	db.backupArchive.directory = invalidDirectory

	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	var ids [2]uint64
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			node, err := child.CreateNode(CreateNodeOptions{})
			ids[0] = node.ID
			return err
		},
		func(child *Tx) error {
			node, err := child.CreateNode(CreateNodeOptions{})
			ids[1] = node.ID
			return err
		},
	}, 1<<20)
	if !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("commit error = %v, want ErrCommitOutcomeUnknown", err)
	}
	if len(results) != len(ids) {
		t.Fatalf("result count = %d, want %d", len(results), len(ids))
	}
	for i, result := range results {
		if result.state != orderedPageUnsettled || !result.evaluated || result.commitID != 0 {
			t.Fatalf("result %d = %+v, want evaluated unsettled result without commit ID", i, result)
		}
	}
	if err := parent.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Begin(false); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("next Begin error = %v, want ErrRecoveryRequired", err)
	}
	if err := db.Checkpoint(); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Checkpoint error = %v, want ErrRecoveryRequired", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.commitID != uint64(len(ids)) {
		t.Fatalf("reopened commit ID = %d, want %d", reopened.commitID, len(ids))
	}
	for i, id := range ids {
		node, err := reopened.graph.ReadNode(id)
		if err != nil || node == nil || node.ID != id {
			t.Fatalf("reopened child %d = %v, %v", i, node, err)
		}
	}
	feed, err := reopened.ReadStream(changeStreamName, 0, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(feed) != len(ids) {
		t.Fatalf("changefeed count = %d, want %d", len(feed), len(ids))
	}
	for i, receipt := range feed {
		payload, ok := receipt.Payload.(map[string]any)
		if !ok || receipt.Sequence != uint64(i+1) || receipt.Kind != "node.insert" || payload["node_id"] != int64(ids[i]) {
			t.Fatalf("receipt %d = %#v, want node.insert for child %d", i, receipt, ids[i])
		}
	}
}
