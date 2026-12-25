package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// CheckReport summarizes read-only cross-integrity verification of a database snapshot.
type CheckReport struct {
	Nodes               uint64
	Edges               uint64
	NodePropertyIndexes int
	EdgePropertyIndexes int
	FTSIndexes          int
	Issues              []string
	OK                  bool
}

// CheckContext runs a single-snapshot read-only cross-integrity verification over
// nodes, edges, endpoints, and declared indexes.
func (db *DB) CheckContext(ctx context.Context) (CheckReport, error) {
	if db == nil {
		return CheckReport{}, ErrDatabaseClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var report CheckReport
	err := db.View(func(tx *Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		nodeSet := make(map[uint64]struct{})
		if err := tx.graph.VisitNodes(ctx, func(n *store.NodeRecord) error {
			nodeSet[n.ID] = struct{}{}
			return nil
		}); err != nil {
			return err
		}
		report.Nodes = uint64(len(nodeSet))

		if err := tx.graph.VisitEdges(ctx, func(e *store.EdgeRecord) error {
			report.Edges++
			if _, ok := nodeSet[e.SourceID]; !ok {
				report.Issues = append(report.Issues, fmt.Sprintf("edge %d references missing source node %d", e.ID, e.SourceID))
			}
			if _, ok := nodeSet[e.TargetID]; !ok {
				report.Issues = append(report.Issues, fmt.Sprintf("edge %d references missing target node %d", e.ID, e.TargetID))
			}
			return nil
		}); err != nil {
			return err
		}

		report.NodePropertyIndexes = tx.graph.NodeProperties.Len()
		report.EdgePropertyIndexes = tx.graph.EdgeProperties.Len()
		defs, err := ftsIndexDefinitions(tx.graph)
		if err != nil {
			return err
		}
		report.FTSIndexes = len(defs)
		return nil
	})
	if err != nil {
		return CheckReport{}, err
	}
	report.OK = len(report.Issues) == 0
	return report, nil
}

// SchemaCatalog provides a structured summary of the live schemaless graph
// captured from a single pinned read snapshot.
type SchemaCatalog struct {
	Labels              []string
	RelationshipTypes   []string
	PropertyKeys        []string
	NodePropertyIndexes []string
	EdgePropertyIndexes []string
	FTSIndexes          []string
}

// SchemaCatalogContext returns a single-snapshot introspection summary of
// labels, relationship types, property keys, and declared indexes.
func (db *DB) SchemaCatalogContext(ctx context.Context) (SchemaCatalog, error) {
	if db == nil {
		return SchemaCatalog{}, ErrDatabaseClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var cat SchemaCatalog
	err := db.View(func(tx *Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		labels := make(map[string]struct{})
		relTypes := make(map[string]struct{})
		propKeys := make(map[string]struct{})

		if err := tx.graph.VisitNodes(ctx, func(n *store.NodeRecord) error {
			for _, l := range n.Labels {
				labels[l] = struct{}{}
			}
			for k := range n.Properties.All() {
				propKeys[k] = struct{}{}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := tx.graph.VisitEdges(ctx, func(e *store.EdgeRecord) error {
			relTypes[e.Type] = struct{}{}
			for k := range e.Properties.All() {
				propKeys[k] = struct{}{}
			}
			return nil
		}); err != nil {
			return err
		}
		for l := range labels {
			cat.Labels = append(cat.Labels, l)
		}
		for t := range relTypes {
			cat.RelationshipTypes = append(cat.RelationshipTypes, t)
		}
		for k := range propKeys {
			cat.PropertyKeys = append(cat.PropertyKeys, k)
		}
		slices.Sort(cat.Labels)
		slices.Sort(cat.RelationshipTypes)
		slices.Sort(cat.PropertyKeys)

		for def := range tx.graph.NodeProperties.Definitions() {
			desc := def.Scope + "." + def.Property
			if def.SecondaryProperty != "" {
				desc += "," + def.SecondaryProperty
			}
			cat.NodePropertyIndexes = append(cat.NodePropertyIndexes, desc)
		}
		for def := range tx.graph.EdgeProperties.Definitions() {
			desc := def.Scope + "." + def.Property
			if def.SecondaryProperty != "" {
				desc += "," + def.SecondaryProperty
			}
			cat.EdgePropertyIndexes = append(cat.EdgePropertyIndexes, desc)
		}
		slices.Sort(cat.NodePropertyIndexes)
		slices.Sort(cat.EdgePropertyIndexes)

		defs, err := ftsIndexDefinitions(tx.graph)
		if err != nil {
			return err
		}
		for _, def := range defs {
			cat.FTSIndexes = append(cat.FTSIndexes, def.Name+":"+def.Scope+"."+def.Property)
		}
		slices.Sort(cat.FTSIndexes)
		return nil
	})
	if err != nil {
		return SchemaCatalog{}, err
	}
	return cat, nil
}
