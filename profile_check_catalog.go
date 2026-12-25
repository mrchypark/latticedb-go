package latticedb

import (
	"context"
	"slices"
	"time"

	"github.com/mrchypark/latticedb-go/internal/engine"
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
type CheckReport = engine.CheckReport

// CheckContext runs a single-snapshot read-only cross-integrity verification
// over nodes, edges, endpoints, and declared indexes.
func (db *DB) CheckContext(ctx context.Context) (CheckReport, error) {
	inner, err := db.requireOpen()
	if err != nil {
		return CheckReport{}, wrapError(err)
	}
	report, err := inner.CheckContext(ctx)
	return report, wrapError(err)
}

// SchemaCatalog provides a structured summary of the live schemaless graph.
type SchemaCatalog = engine.SchemaCatalog

// SchemaCatalogContext returns a single-snapshot introspection summary of
// labels, relationship types, property keys, and declared indexes.
func (db *DB) SchemaCatalogContext(ctx context.Context) (SchemaCatalog, error) {
	inner, err := db.requireOpen()
	if err != nil {
		return SchemaCatalog{}, wrapError(err)
	}
	cat, err := inner.SchemaCatalogContext(ctx)
	return cat, wrapError(err)
}
