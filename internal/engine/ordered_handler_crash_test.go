package engine

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
)

const (
	orderedHandlerCrashPathEnv   = "LATTICEDB_ORDERED_HANDLER_CRASH_PATH"
	orderedHandlerCrashModeEnv   = "LATTICEDB_ORDERED_HANDLER_CRASH_MODE"
	orderedHandlerCrashMarkerEnv = "LATTICEDB_ORDERED_HANDLER_CRASH_MARKER"

	orderedHandlerCrashBeforeCommit = "before-physical-commit"
	orderedHandlerCrashAfterAck     = "after-group-ack"
	orderedHandlerCrashBeforeMarker = 104
	orderedHandlerCrashAfterMarker  = 105
)

func TestOrderedHandlerCrashChild(t *testing.T) {
	path := os.Getenv(orderedHandlerCrashPathEnv)
	if path == "" {
		return
	}
	marker, err := strconv.Atoi(os.Getenv(orderedHandlerCrashMarkerEnv))
	if err != nil {
		t.Fatal(err)
	}
	mode := os.Getenv(orderedHandlerCrashModeEnv)
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	rejection := errors.New("reject with durable handler receipt")
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
		{Apply: func(*Tx) error { return rejection }, OnReject: func(tx *Tx, cause error) error {
			if !errors.Is(cause, rejection) {
				return cause
			}
			return tx.PutAppMetadata([]byte("receipt/handler"), []byte("recorded"))
		}},
		{Apply: func(tx *Tx) error {
			if mode == orderedHandlerCrashBeforeCommit {
				os.Exit(marker)
			}
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Suffix"}})
			return err
		}},
	})
	if mode != orderedHandlerCrashAfterAck {
		t.Fatalf("ordered handler group returned before crash: mode=%q results=%+v err=%v", mode, results, err)
	}
	if err != nil || len(results) != 2 || results[0].Outcome != OrderedUpdateRejected || results[1].Outcome != OrderedUpdateCommitted || results[1].CommitID != 2 {
		t.Fatalf("ordered handler results=%+v err=%v", results, err)
	}
	os.Exit(marker)
}

func TestOrderedUpdateItemsHandlerCrashAtomicity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    string
		marker  int
		present bool
	}{
		{name: "after handler before physical commit", mode: orderedHandlerCrashBeforeCommit, marker: orderedHandlerCrashBeforeMarker},
		{name: "after group acknowledgement", mode: orderedHandlerCrashAfterAck, marker: orderedHandlerCrashAfterMarker, present: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ordered-handler-crash")
			command := exec.Command(os.Args[0], "-test.run=^TestOrderedHandlerCrashChild$")
			command.Env = append(os.Environ(),
				orderedHandlerCrashPathEnv+"="+path,
				orderedHandlerCrashModeEnv+"="+tc.mode,
				orderedHandlerCrashMarkerEnv+"="+strconv.Itoa(tc.marker),
			)
			output, err := command.CombinedOutput()
			exitErr, ok := err.(*exec.ExitError)
			if err == nil || !ok || exitErr.ExitCode() != tc.marker {
				t.Fatalf("crash child error=%v exit=%v, want marker %d\n%s", err, exitErr, tc.marker, output)
			}

			db, err := Open(path, OpenOptions{PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.View(func(tx *Tx) error {
				receipt, found, err := tx.GetAppMetadata([]byte("receipt/handler"))
				if err != nil || found != tc.present || found && string(receipt) != "recorded" {
					t.Fatalf("receipt=%q found=%t err=%v, want present=%t", receipt, found, err, tc.present)
				}
				count, err := db.graph.NodeCount()
				if err != nil || count != map[bool]uint64{false: 0, true: 1}[tc.present] {
					t.Fatalf("suffix node count=%d err=%v, want present=%t", count, err, tc.present)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
