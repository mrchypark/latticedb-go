package exporter

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

func TestPageBackedExportMatchesInMemoryGraph(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pages.db")
	db, err := pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	writeTx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	pageGraph := &store.PageGraph{Tx: writeTx}
	nodes := []*store.NodeRecord{
		{ID: 1, Labels: []string{"Z", "A"}, Properties: store.PropertiesFromMap(map[string]any{"name": "one"})},
		{ID: 2, Labels: []string{"B"}, Properties: store.PropertiesFromMap(map[string]any{"name": "two"})},
	}
	edges := []*store.EdgeRecord{
		{ID: 9, SourceID: 2, TargetID: 1, Type: "Z"},
		{ID: 7, SourceID: 1, TargetID: 2, Type: "B"},
		{ID: 3, SourceID: 1, TargetID: 1, Type: "A"},
	}
	for _, node := range nodes {
		if err := pageGraph.PutNode(node); err != nil {
			t.Fatal(err)
		}
	}
	for _, edge := range edges {
		if err := pageGraph.PutEdge(edge); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeTx.Commit(); err != nil {
		t.Fatal(err)
	}
	readTx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = readTx.Rollback()
		_ = db.Close()
	})

	disk := store.NewGraphState()
	disk.PageBase = &store.PageGraph{Tx: readTx}
	memory := store.NewGraphState()
	for _, node := range nodes {
		memory.Nodes.Set(node.ID, node)
	}
	for _, edge := range edges {
		memory.Edges.Set(edge.ID, edge)
	}
	ctx := context.Background()
	for _, format := range []ExportFormat{ExportFormatJSON, ExportFormatJSONL, ExportFormatDOT} {
		var want, got bytes.Buffer
		if err := ExportGraphContextTo(ctx, memory, format, &want); err != nil {
			t.Fatalf("memory %s: %v", format, err)
		}
		if err := ExportGraphContextTo(ctx, disk, format, &got); err != nil {
			t.Fatalf("disk %s: %v", format, err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Errorf("%s output differs\n got: %s\nwant: %s", format, got.Bytes(), want.Bytes())
		}
	}

	for _, graph := range []*store.GraphState{memory, disk} {
		if _, err := DumpGraphContextWithOptions(ctx, graph, ExportOptions{MaxRecords: 4}); err != ErrOutputLimit {
			t.Fatalf("MaxRecords on %T graph = %v, want %v", graph.PageBase, err, ErrOutputLimit)
		}
	}

	csvFiles := func(graph *store.GraphState, outputPath string) ([]byte, []byte) {
		t.Helper()
		manifestData, err := ExportGraphContextWithOptions(ctx, graph, ExportFormatCSV, outputPath, ExportOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var manifest csvManifest
		if err := json.Unmarshal(manifestData, &manifest); err != nil {
			t.Fatal(err)
		}
		nodes, err := os.ReadFile(filepath.Join(filepath.Dir(outputPath), manifest.Nodes))
		if err != nil {
			t.Fatal(err)
		}
		edges, err := os.ReadFile(filepath.Join(filepath.Dir(outputPath), manifest.Edges))
		if err != nil {
			t.Fatal(err)
		}
		return nodes, edges
	}
	wantNodes, wantEdges := csvFiles(memory, filepath.Join(t.TempDir(), "memory.csv"))
	gotNodes, gotEdges := csvFiles(disk, filepath.Join(t.TempDir(), "disk.csv"))
	if !bytes.Equal(gotNodes, wantNodes) || !bytes.Equal(gotEdges, wantEdges) {
		t.Fatalf("CSV differs: nodes equal=%v edges equal=%v", bytes.Equal(gotNodes, wantNodes), bytes.Equal(gotEdges, wantEdges))
	}
}

func TestPageBackedExportRejectsMissingPrimaryEdgeAndPreservesDestination(t *testing.T) {
	directory := t.TempDir()
	databasePath := filepath.Join(directory, "database")
	if err := os.Mkdir(databasePath, 0o700); err != nil {
		t.Fatal(err)
	}
	pages, err := pagestore.Open(filepath.Join(databasePath, "state.json.pages"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	write, err := pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	for _, id := range []uint64{1, 2} {
		if err := page.PutNode(&store.NodeRecord{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := page.PutEdge(&store.EdgeRecord{ID: 10, SourceID: 1, TargetID: 2, Type: "LINK"}); err != nil {
		t.Fatal(err)
	}
	if err := page.PutCatalog(store.PageCatalog{
		DatabaseID: "0123456789abcdef0123456789abcdef",
		CommitID:   1,
		NextNodeID: 3,
		NextEdgeID: 11,
		Nodes:      2,
		Edges:      1,
		History:    [32]byte{1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	write, err = pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	var edgeKey [8]byte
	binary.BigEndian.PutUint64(edgeKey[:], 10)
	if err := write.Delete("edges", edgeKey[:]); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := pages.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := Dump(databasePath); err == nil || !strings.Contains(err.Error(), "catalog disagrees") {
		t.Fatalf("Dump error = %v, want edge catalog mismatch", err)
	}
	destination := filepath.Join(directory, "graph.json")
	const original = "existing destination"
	if err := os.WriteFile(destination, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	graph, closeGraph, err := loadExportGraph(databasePath)
	if err != nil {
		t.Fatal(err)
	}
	defer closeGraph()
	if _, err := ExportGraphContext(context.Background(), graph, ExportFormatJSON, destination); err == nil {
		t.Fatal("canonical export accepted a missing primary edge")
	}
	contents, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != original {
		t.Fatalf("destination changed after rejected export: %q", contents)
	}
}

type firstEdgeMemoryWriter struct {
	baseline runtime.MemStats
	delta    uint64
	measured bool
}

func (writer *firstEdgeMemoryWriter) Write(value []byte) (int, error) {
	if !writer.measured && bytes.Contains(value, []byte(`"source"`)) {
		writer.measured = true
		runtime.GC()
		var current runtime.MemStats
		runtime.ReadMemStats(&current)
		if current.HeapAlloc > writer.baseline.HeapAlloc {
			writer.delta = current.HeapAlloc - writer.baseline.HeapAlloc
		}
	}
	return len(value), nil
}

func TestPageBackedDumpBoundsSortingMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payload.pages")
	db, err := pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	for _, id := range []uint64{1, 2} {
		if err := page.PutNode(&store.NodeRecord{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	payload := strings.Repeat("x", 256<<10)
	for id := uint64(10); id < 106; id++ {
		edge := &store.EdgeRecord{
			ID:         id,
			SourceID:   1,
			TargetID:   2,
			Type:       "LINK",
			Properties: store.PropertiesFromMap(map[string]any{"payload": payload + strconv.FormatUint(id, 10)}),
		}
		if err := page.PutEdge(edge); err != nil {
			t.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = read.Rollback()
		_ = db.Close()
	})
	graph := store.NewGraphState()
	graph.PageBase = &store.PageGraph{Tx: read}
	writer := &firstEdgeMemoryWriter{}
	runtime.GC()
	runtime.ReadMemStats(&writer.baseline)
	if err := DumpGraphContextTo(context.Background(), graph, writer); err != nil {
		t.Fatal(err)
	}
	if !writer.measured {
		t.Fatal("did not observe the first exported edge")
	}
	t.Logf("first-edge retained heap increase: %d bytes", writer.delta)
	if writer.delta >= 8<<20 {
		t.Fatalf("canonical sort retained %d bytes before emitting the first edge", writer.delta)
	}
}

func TestPageBackedDumpBoundsDistinctTypeBatchMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "long-types.pages")
	db, err := pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	page := &store.PageGraph{Tx: write}
	for _, id := range []uint64{1, 2} {
		if err := page.PutNode(&store.NodeRecord{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(10); id < 522; id++ {
		prefix := strconv.FormatUint(id, 10)
		edge := &store.EdgeRecord{
			ID:       id,
			SourceID: 1,
			TargetID: 2,
			Type:     prefix + strings.Repeat("x", 30_000-len(prefix)),
		}
		if err := page.PutEdge(edge); err != nil {
			t.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = read.Rollback()
		_ = db.Close()
	})
	graph := store.NewGraphState()
	graph.PageBase = &store.PageGraph{Tx: read}
	writer := &firstEdgeMemoryWriter{}
	runtime.GC()
	runtime.ReadMemStats(&writer.baseline)
	if err := DumpGraphContextTo(context.Background(), graph, writer); err != nil {
		t.Fatal(err)
	}
	if !writer.measured {
		t.Fatal("did not observe the first exported edge")
	}
	t.Logf("first-edge retained heap increase: %d bytes", writer.delta)
	if writer.delta >= 8<<20 {
		t.Fatalf("long-type canonical sort retained %d bytes before emitting the first edge", writer.delta)
	}
}
