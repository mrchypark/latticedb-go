package engine

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

const (
	orderedGroupCrashPathEnv   = "LATTICEDB_ORDERED_GROUP_CRASH_PATH"
	orderedGroupCrashModeEnv   = "LATTICEDB_ORDERED_GROUP_CRASH_MODE"
	orderedGroupCrashMarkerEnv = "LATTICEDB_ORDERED_GROUP_CRASH_MARKER"

	orderedGroupCrashBeforeCommit = "before-physical-commit"
	orderedGroupCrashAfterGroup   = "after-acknowledged-group"

	orderedGroupMarkerBefore = 71
	orderedGroupMarkerAfter  = 72
)

// TestOrderedGroupCrashChild is the subprocess entry point. Each mode exits
// without defers so the parent observes the same on-disk state as a crash.
func TestOrderedGroupCrashChild(t *testing.T) {
	path := os.Getenv(orderedGroupCrashPathEnv)
	if path == "" {
		return
	}
	marker, err := strconv.Atoi(os.Getenv(orderedGroupCrashMarkerEnv))
	if err != nil {
		t.Fatal(err)
	}
	switch os.Getenv(orderedGroupCrashModeEnv) {
	case orderedGroupCrashBeforeCommit:
		orderedGroupCrashBeforePhysicalCommit(t, path, marker)
	case orderedGroupCrashAfterGroup:
		orderedGroupCrashAfterAcknowledgedGroup(t, path, marker)
	default:
		t.Fatalf("unknown ordered group crash mode %q", os.Getenv(orderedGroupCrashModeEnv))
	}
}

func orderedGroupCrashBeforePhysicalCommit(t *testing.T, path string, marker int) {
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			if _, err := child.CreateNode(CreateNodeOptions{Labels: []string{"StagedFirst"}}); err != nil {
				return err
			}
			return nil
		},
		func(child *Tx) error {
			os.Exit(marker)
			return nil
		},
	}, 1<<20)
	t.Fatalf("ordered group returned before crash: %v", err)
}

func orderedGroupCrashAfterAcknowledgedGroup(t *testing.T, path string, marker int) {
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: path + ".archive"})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Ordered"}, Properties: map[string]any{"position": int64(1)}})
			return err
		},
		func(child *Tx) error {
			_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Ordered"}, Properties: map[string]any{"position": int64(2)}})
			return err
		},
	}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].state != orderedPageCommitted || results[1].state != orderedPageCommitted || results[0].commitID != 1 || results[1].commitID != 2 {
		t.Fatalf("ordered group results = %+v", results)
	}
	if err := parent.Rollback(); err != nil {
		t.Fatal(err)
	}
	os.Exit(marker)
}

func runOrderedGroupCrashChild(t *testing.T, path, mode string, marker int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOrderedGroupCrashChild$", "-test.v")
	command.Env = append(os.Environ(),
		orderedGroupCrashPathEnv+"="+path,
		orderedGroupCrashModeEnv+"="+mode,
		orderedGroupCrashMarkerEnv+"="+strconv.Itoa(marker),
	)
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("child %s exited cleanly, want marker %d\n%s", mode, marker, output)
	}
	exitErr, ok := err.(*exec.ExitError)
	if !ok {
		t.Fatalf("child %s: %v\n%s", mode, err, output)
	}
	if exitErr.ExitCode() != marker {
		t.Fatalf("child %s exit code = %d, want %d\n%s", mode, exitErr.ExitCode(), marker, output)
	}
}

func TestOrderedGroupCrashBeforePhysicalCommitReopensEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-before.pages")
	runOrderedGroupCrashChild(t, path, orderedGroupCrashBeforeCommit, orderedGroupMarkerBefore)
	db, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.commitID != 0 {
		t.Fatalf("commit ID = %d, want 0", db.commitID)
	}
	count, err := db.graph.NodeCount()
	if err != nil || count != 0 {
		t.Fatalf("node count = %d, %v; want 0", count, err)
	}
	feed, err := db.ReadStream(changeStreamName, 0, 10, 0)
	if err != nil || len(feed) != 0 {
		t.Fatalf("changefeed receipt = %v, %v; want none", feed, err)
	}
}

func TestOrderedGroupCrashAfterAcknowledgementReopensExactGroup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-after.pages")
	runOrderedGroupCrashChild(t, path, orderedGroupCrashAfterGroup, orderedGroupMarkerAfter)
	db, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.commitID != 2 {
		t.Fatalf("commit ID = %d, want 2", db.commitID)
	}
	read, err := db.pages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := read.Get("archive-outbox-groups", pageCommitKey(1))
	if rollbackErr := read.Rollback(); err != nil {
		t.Fatal(err)
	} else if rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	if err != nil || len(certificate) != 9 {
		t.Fatalf("durable grouped certificate = %x, %v", certificate, err)
	}
	if err := db.View(func(tx *Tx) error {
		for id, want := range map[uint64]int64{1: 1, 2: 2} {
			node, err := tx.GetNode(id)
			if err != nil || node == nil || len(node.Labels) != 1 || node.Labels[0] != "Ordered" || node.Properties["position"] != want {
				t.Fatalf("node %d = %#v, %v", id, node, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
