package latticedb

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// ImportOptions configures streaming bulk import from JSONL.
type ImportOptions struct {
	BatchSize int
}

// ImportStats reports how many nodes and edges were imported.
type ImportStats struct {
	NodesImported uint64
	EdgesImported uint64
}

type jsonlImportRecord struct {
	Kind       string         `json:"kind"`
	ID         uint64         `json:"id"`
	Labels     []string       `json:"labels"`
	Type       string         `json:"type"`
	SourceID   uint64         `json:"source_id"`
	TargetID   uint64         `json:"target_id"`
	Properties map[string]any `json:"properties"`
}

// ImportJSONLContext streams nodes and edges from a JSONL reader (symmetric
// with ExportFormatJSONL) in bounded write transactions, remapping source/target
// node IDs deterministically.
func (db *DB) ImportJSONLContext(ctx context.Context, r io.Reader, opts ImportOptions) (ImportStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		return ImportStats{}, fmt.Errorf("%w: import reader must not be nil", ErrInvalidArgument)
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 500
	}

	var nodes []jsonlImportRecord
	var edges []jsonlImportRecord
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return ImportStats{}, err
		}
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec jsonlImportRecord
		dec := json.NewDecoder(strings.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&rec); err != nil {
			return ImportStats{}, fmt.Errorf("import JSONL line %d: %w", lineNo, err)
		}
		rec.Properties = normalizeJSONNumbers(rec.Properties)
		switch rec.Kind {
		case "node":
			nodes = append(nodes, rec)
		case "edge":
			edges = append(edges, rec)
		default:
			return ImportStats{}, fmt.Errorf("import JSONL line %d: unsupported record kind %q", lineNo, rec.Kind)
		}
	}
	if err := scanner.Err(); err != nil {
		return ImportStats{}, err
	}

	idMap := make(map[uint64]NodeID, len(nodes))
	var stats ImportStats

	// Import nodes in bounded batches. Stage ID mappings and counts until commit succeeds.
	for start := 0; start < len(nodes); start += batchSize {
		end := min(start+batchSize, len(nodes))
		batch := nodes[start:end]
		stagedIDs := make(map[uint64]NodeID, len(batch))
		if err := db.UpdateContext(ctx, func(tx *Tx) error {
			for _, rec := range batch {
				created, err := tx.CreateNode(CreateNodeOptions{
					Labels:     rec.Labels,
					Properties: rec.Properties,
				})
				if err != nil {
					return err
				}
				if rec.ID != 0 {
					stagedIDs[rec.ID] = created.ID
				}
			}
			return nil
		}); err != nil {
			return stats, err
		}
		for oldID, newID := range stagedIDs {
			idMap[oldID] = newID
		}
		stats.NodesImported += uint64(len(batch))
	}

	// Import edges in bounded batches. Reject missing endpoints instead of linking arbitrary IDs.
	for start := 0; start < len(edges); start += batchSize {
		end := min(start+batchSize, len(edges))
		batch := edges[start:end]
		if err := db.UpdateContext(ctx, func(tx *Tx) error {
			for _, rec := range batch {
				src, okSrc := idMap[rec.SourceID]
				if !okSrc {
					return fmt.Errorf("%w: import edge references unknown source_id %d", ErrInvalidArgument, rec.SourceID)
				}
				dst, okDst := idMap[rec.TargetID]
				if !okDst {
					return fmt.Errorf("%w: import edge references unknown target_id %d", ErrInvalidArgument, rec.TargetID)
				}
				if _, err := tx.CreateEdge(src, dst, rec.Type, CreateEdgeOptions{
					Properties: rec.Properties,
				}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return stats, err
		}
		stats.EdgesImported += uint64(len(batch))
	}
	return stats, nil
}

func normalizeJSONNumbers(m map[string]any) map[string]any {
	if len(m) == 0 {
		return m
	}
	for k, v := range m {
		m[k] = normalizeJSONValue(v)
	}
	return m
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case map[string]any:
		return normalizeJSONNumbers(x)
	case []any:
		for i := range x {
			x[i] = normalizeJSONValue(x[i])
		}
		return x
	default:
		return v
	}
}
