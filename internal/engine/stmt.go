package engine

import (
	"context"
	"fmt"
	"iter"
	"slices"
)

// Stmt is a compiled, immutable Cypher query plan bound to a DB.
type Stmt struct {
	db      *DB
	query   string
	plan    *queryPlan
	proc    string
	columns []string
}

// RowView provides typed positional access to one streamed result row without
// allocating a per-row map[string]any.
type RowView struct {
	columns []string
	values  []any
}

// NewRowView constructs a RowView over caller-owned column names and values.
func NewRowView(columns []string, values []any) RowView {
	return RowView{columns: columns, values: values}
}

func (r RowView) Columns() []string { return r.columns }
func (r RowView) Len() int          { return len(r.values) }
func (r RowView) Value(i int) any {
	if i < 0 || i >= len(r.values) {
		return nil
	}
	return r.values[i]
}
func (r RowView) Int64(i int) (int64, bool) {
	v, ok := r.Value(i).(int64)
	return v, ok
}
func (r RowView) Float64(i int) (float64, bool) {
	v, ok := r.Value(i).(float64)
	return v, ok
}
func (r RowView) String(i int) (string, bool) {
	v, ok := r.Value(i).(string)
	return v, ok
}
func (r RowView) Bool(i int) (bool, bool) {
	v, ok := r.Value(i).(bool)
	return v, ok
}
func (r RowView) Map() map[string]any {
	m := make(map[string]any, len(r.columns))
	for i, col := range r.columns {
		if i < len(r.values) {
			m[col] = r.values[i]
		}
	}
	return m
}

// Prepare compiles a Cypher query once into an immutable reusable Stmt handle.
func (db *DB) Prepare(query string) (*Stmt, error) {
	if db == nil {
		return nil, ErrDatabaseClosed
	}
	if len(query) > maxQueryBytes {
		return nil, fmt.Errorf("%w: query exceeds %d bytes", ErrResourceLimit, maxQueryBytes)
	}
	if proc, ok := matchCatalogProcedure(query); ok {
		return &Stmt{db: db, query: query, proc: proc}, nil
	}
	plan, err := db.cachedQueryPlan(query)
	if err != nil {
		return nil, &QueryError{Stage: QueryErrorStageParse, Err: err}
	}
	var cols []string
	if plan.returnClause != nil {
		for _, p := range plan.returnClause.Projections {
			cols = append(cols, p.Alias)
		}
		if plan.returnClause.CountAlias != "" && len(cols) == 0 {
			cols = append(cols, plan.returnClause.CountAlias)
		}
	}
	return &Stmt{db: db, query: query, plan: plan, columns: cols}, nil
}

// QueryContext executes the prepared statement and returns materialized rows.
func (s *Stmt) QueryContext(ctx context.Context, params map[string]any, opts QueryOptions) (QueryResult, error) {
	if s == nil || s.db == nil {
		return QueryResult{}, ErrDatabaseClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.proc != "" {
		return s.db.executeCatalogProcedure(ctx, s.proc, opts)
	}
	budget := newQueryBudget(ctx, opts)
	defer releaseQueryBudget(budget)
	if s.plan.mutates() {
		var result QueryResult
		err := s.db.updateContext(ctx, func(tx *Tx) error {
			var execErr error
			result, execErr = s.plan.execute(tx, params, budget)
			tx.constraintBudget = budget
			return execErr
		})
		if err != nil {
			return QueryResult{}, &QueryError{Stage: QueryErrorStageExecution, Err: err}
		}
		return result, nil
	}
	var result QueryResult
	err := s.db.View(func(tx *Tx) error {
		var execErr error
		result, execErr = s.plan.execute(tx, params, budget)
		return execErr
	})
	if err != nil {
		err = &QueryError{Stage: QueryErrorStageExecution, Err: err}
	}
	return result, err
}

// QueryIterContext streams query results via Go's standard iter.Seq2 cursor,
// reusing a single positional RowView buffer across iterations.
func (s *Stmt) QueryIterContext(ctx context.Context, params map[string]any, opts QueryOptions) iter.Seq2[RowView, error] {
	return func(yield func(RowView, error) bool) {
		res, err := s.QueryContext(ctx, params, opts)
		if err != nil {
			yield(RowView{}, err)
			return
		}
		cols := slices.Clone(res.Columns)
		buf := make([]any, len(cols))
		view := RowView{columns: cols, values: buf}
		for _, row := range res.Rows {
			for i, col := range cols {
				buf[i] = row[col]
			}
			if !yield(view, nil) {
				return
			}
		}
	}
}
