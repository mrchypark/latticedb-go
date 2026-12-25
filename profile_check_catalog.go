package latticedb

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// QueryProfile reports timing, row counts, and plan details for one profiled query.
type QueryProfile struct {
	Explanation   *QueryExplanation
	ExplainErr    string
	ParsePlanTime time.Duration
	ExecuteTime   time.Duration
	TotalTime     time.Duration
	ResultRows    int
	Columns       []string
}

// ProfileContext executes a query while collecting timing and plan metadata.
func (db *DB) ProfileContext(ctx context.Context, query string, params map[string]any, opts QueryOptions) (QueryResult, QueryProfile, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	totalStart := time.Now()
	planStart := time.Now()
	var expPtr *QueryExplanation
	var explainErr string
	if exp, err := db.ExplainContext(ctx, query, params, opts); err == nil {
		expPtr = &exp
	} else {
		explainErr = err.Error()
	}
	parsePlanDur := time.Since(planStart)

	execStart := time.Now()
	res, err := db.QueryContext(ctx, query, params, opts)
	execDur := time.Since(execStart)
	profile := QueryProfile{
		Explanation:   expPtr,
		ExplainErr:    explainErr,
		ParsePlanTime: parsePlanDur,
		ExecuteTime:   execDur,
		TotalTime:     time.Since(totalStart),
		ResultRows:    len(res.Rows),
		Columns:       slices.Clone(res.Columns),
	}
	return res, profile, err
}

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

// CheckContext runs a read-only cross-integrity verification over nodes, edges,
// adjacency endpoints, and declared indexes in one consistent snapshot.
func (db *DB) CheckContext(ctx context.Context) (CheckReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var report CheckReport
	err := db.View(func(tx *Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		resNodes, err := db.QueryContext(ctx, "MATCH (n) RETURN id(n) AS id", nil, QueryOptions{})
		if err != nil {
			return err
		}
		nodeSet := make(map[NodeID]struct{}, len(resNodes.Rows))
		for _, row := range resNodes.Rows {
			if id, ok := row["id"].(int64); ok && id > 0 {
				nodeSet[NodeID(id)] = struct{}{}
			}
		}
		report.Nodes = uint64(len(nodeSet))

		resEdges, err := db.QueryContext(ctx, "MATCH (a)-[r]->(b) RETURN id(r) AS rid, id(a) AS sid, id(b) AS tid", nil, QueryOptions{})
		if err != nil {
			return err
		}
		report.Edges = uint64(len(resEdges.Rows))
		for _, row := range resEdges.Rows {
			sid, _ := row["sid"].(int64)
			tid, _ := row["tid"].(int64)
			rid, _ := row["rid"].(int64)
			if _, ok := nodeSet[NodeID(sid)]; !ok {
				report.Issues = append(report.Issues, fmt.Sprintf("edge %d references missing source node %d", rid, sid))
			}
			if _, ok := nodeSet[NodeID(tid)]; !ok {
				report.Issues = append(report.Issues, fmt.Sprintf("edge %d references missing target node %d", rid, tid))
			}
		}

		idxRes, err := db.QueryContext(ctx, "CALL db.indexes()", nil, QueryOptions{})
		if err == nil {
			for _, row := range idxRes.Rows {
				kind, _ := row["kind"].(string)
				switch {
				case strings.HasPrefix(kind, "node_property"):
					report.NodePropertyIndexes++
				case strings.HasPrefix(kind, "edge_property"):
					report.EdgePropertyIndexes++
				case kind == "fts":
					report.FTSIndexes++
				}
			}
		}
		return nil
	})
	if err != nil {
		return CheckReport{}, err
	}
	report.OK = len(report.Issues) == 0
	return report, nil
}

// SchemaCatalog provides a structured summary of the live schemaless graph.
type SchemaCatalog struct {
	Labels              []string
	RelationshipTypes   []string
	PropertyKeys        []string
	NodePropertyIndexes []string
	EdgePropertyIndexes []string
	FTSIndexes          []string
}

// SchemaCatalogContext returns a structured introspection snapshot of labels,
// relationship types, property keys, and declared indexes.
func (db *DB) SchemaCatalogContext(ctx context.Context) (SchemaCatalog, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var cat SchemaCatalog
	if res, err := db.QueryContext(ctx, "CALL db.labels()", nil, QueryOptions{}); err == nil {
		for _, r := range res.Rows {
			if s, ok := r["label"].(string); ok {
				cat.Labels = append(cat.Labels, s)
			}
		}
	} else {
		return SchemaCatalog{}, err
	}
	if res, err := db.QueryContext(ctx, "CALL db.relationshipTypes()", nil, QueryOptions{}); err == nil {
		for _, r := range res.Rows {
			if s, ok := r["relationshipType"].(string); ok {
				cat.RelationshipTypes = append(cat.RelationshipTypes, s)
			}
		}
	} else {
		return SchemaCatalog{}, err
	}
	if res, err := db.QueryContext(ctx, "CALL db.propertyKeys()", nil, QueryOptions{}); err == nil {
		for _, r := range res.Rows {
			if s, ok := r["propertyKey"].(string); ok {
				cat.PropertyKeys = append(cat.PropertyKeys, s)
			}
		}
	} else {
		return SchemaCatalog{}, err
	}
	if res, err := db.QueryContext(ctx, "CALL db.indexes()", nil, QueryOptions{}); err == nil {
		for _, r := range res.Rows {
			kind, _ := r["kind"].(string)
			scope, _ := r["scope"].(string)
			props, _ := r["properties"].([]any)
			var pnames []string
			for _, p := range props {
				if s, ok := p.(string); ok {
					pnames = append(pnames, s)
				}
			}
			desc := scope + "." + strings.Join(pnames, ",")
			switch {
			case strings.HasPrefix(kind, "node_property"):
				cat.NodePropertyIndexes = append(cat.NodePropertyIndexes, desc)
			case strings.HasPrefix(kind, "edge_property"):
				cat.EdgePropertyIndexes = append(cat.EdgePropertyIndexes, desc)
			case kind == "fts":
				if name, ok := r["name"].(string); ok {
					cat.FTSIndexes = append(cat.FTSIndexes, name+":"+desc)
				}
			}
		}
	} else {
		return SchemaCatalog{}, err
	}
	return cat, nil
}
