package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func matchCatalogProcedure(query string) (string, bool) {
	trimmed := strings.TrimSpace(query)
	if len(trimmed) < 5 || !strings.EqualFold(trimmed[:5], "CALL ") {
		return "", false
	}
	body := strings.TrimSpace(trimmed[5:])
	body = strings.TrimSuffix(body, ";")
	body = strings.TrimSpace(body)
	switch strings.ToLower(body) {
	case "db.labels()":
		return "db.labels", true
	case "db.relationshiptypes()":
		return "db.relationshipTypes", true
	case "db.propertykeys()":
		return "db.propertyKeys", true
	case "db.indexes()":
		return "db.indexes", true
	default:
		return "", false
	}
}

func (db *DB) executeCatalogProcedure(ctx context.Context, proc string, opts QueryOptions) (QueryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := newQueryBudget(ctx, opts)
	defer releaseQueryBudget(budget)
	var result QueryResult
	err := db.View(func(tx *Tx) error {
		var err error
		result, err = tx.executeCatalogProcedure(ctx, proc, budget)
		return err
	})
	if err != nil {
		return QueryResult{}, &QueryError{Stage: QueryErrorStageExecution, Err: err}
	}
	return result, nil
}

func (tx *Tx) executeCatalogProcedure(ctx context.Context, proc string, budget *queryBudget) (QueryResult, error) {
	switch proc {
	case "db.labels":
		seen := make(map[string]struct{})
		if err := tx.graph.VisitNodes(ctx, func(n *store.NodeRecord) error {
			if err := budget.check(1, len(seen)); err != nil {
				return err
			}
			for _, l := range n.Labels {
				seen[l] = struct{}{}
			}
			return nil
		}); err != nil {
			return QueryResult{}, err
		}
		labels := make([]string, 0, len(seen))
		for l := range seen {
			labels = append(labels, l)
		}
		slices.Sort(labels)
		rows := make([]map[string]any, len(labels))
		for i, l := range labels {
			rows[i] = map[string]any{"label": l}
		}
		return QueryResult{Columns: []string{"label"}, Rows: rows}, nil

	case "db.relationshipTypes":
		seen := make(map[string]struct{})
		if err := tx.graph.VisitEdges(ctx, func(e *store.EdgeRecord) error {
			if err := budget.check(1, len(seen)); err != nil {
				return err
			}
			seen[e.Type] = struct{}{}
			return nil
		}); err != nil {
			return QueryResult{}, err
		}
		types := make([]string, 0, len(seen))
		for t := range seen {
			types = append(types, t)
		}
		slices.Sort(types)
		rows := make([]map[string]any, len(types))
		for i, t := range types {
			rows[i] = map[string]any{"relationshipType": t}
		}
		return QueryResult{Columns: []string{"relationshipType"}, Rows: rows}, nil

	case "db.propertyKeys":
		seen := make(map[string]struct{})
		if err := tx.graph.VisitNodes(ctx, func(n *store.NodeRecord) error {
			if err := budget.check(1, len(seen)); err != nil {
				return err
			}
			for k := range n.Properties.All() {
				seen[k] = struct{}{}
			}
			return nil
		}); err != nil {
			return QueryResult{}, err
		}
		if err := tx.graph.VisitEdges(ctx, func(e *store.EdgeRecord) error {
			if err := budget.check(1, len(seen)); err != nil {
				return err
			}
			for k := range e.Properties.All() {
				seen[k] = struct{}{}
			}
			return nil
		}); err != nil {
			return QueryResult{}, err
		}
		keys := make([]string, 0, len(seen))
		for k := range seen {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		rows := make([]map[string]any, len(keys))
		for i, k := range keys {
			rows[i] = map[string]any{"propertyKey": k}
		}
		return QueryResult{Columns: []string{"propertyKey"}, Rows: rows}, nil

	case "db.indexes":
		var rows []map[string]any
		for def := range tx.graph.NodeProperties.Definitions() {
			props := []any{def.Property}
			kind := "node_property"
			if def.SecondaryProperty != "" {
				props = append(props, def.SecondaryProperty)
				kind = "node_property_composite"
			}
			rows = append(rows, map[string]any{
				"kind":       kind,
				"scope":      def.Scope,
				"properties": props,
			})
		}
		for def := range tx.graph.EdgeProperties.Definitions() {
			props := []any{def.Property}
			kind := "edge_property"
			if def.SecondaryProperty != "" {
				props = append(props, def.SecondaryProperty)
				kind = "edge_property_composite"
			}
			rows = append(rows, map[string]any{
				"kind":       kind,
				"scope":      def.Scope,
				"properties": props,
			})
		}
		if defs, err := ftsIndexDefinitions(tx.graph); err == nil {
			for _, def := range defs {
				rows = append(rows, map[string]any{
					"kind":       "fts",
					"name":       def.Name,
					"scope":      def.Scope,
					"properties": []any{def.Property},
				})
			}
		}
		for ns := range tx.graph.VectorNamespaces {
			rows = append(rows, map[string]any{
				"kind":       "vector_namespace",
				"scope":      ns.Scope,
				"properties": []any{ns.Property},
			})
		}
		return QueryResult{Columns: []string{"kind", "scope", "properties"}, Rows: rows}, nil
	default:
		return QueryResult{}, fmt.Errorf("%w: unknown procedure %q", ErrUnsupportedOption, proc)
	}
}
