package latticedb

import (
	"context"
	"iter"

	"github.com/mrchypark/latticedb-go/internal/engine"
)

// Stmt is a compiled, reusable Cypher query handle.
type Stmt struct {
	inner *engine.Stmt
}

// RowView provides typed positional access to one streamed result row without
// allocating a per-row map.
type RowView = engine.RowView

// Prepare compiles a Cypher query once into a reusable Stmt.
func (db *DB) Prepare(query string) (*Stmt, error) {
	inner, err := db.requireOpen()
	if err != nil {
		return nil, wrapError(err)
	}
	stmt, err := inner.Prepare(query)
	if err != nil {
		return nil, wrapError(err)
	}
	return &Stmt{inner: stmt}, nil
}

// QueryContext executes the prepared statement and returns materialized rows.
func (s *Stmt) QueryContext(ctx context.Context, params map[string]any, opts QueryOptions) (QueryResult, error) {
	if s == nil || s.inner == nil {
		return QueryResult{}, wrapError(ErrDatabaseClosed)
	}
	res, err := s.inner.QueryContext(ctx, params, engine.QueryOptions{
		MaxRows:           opts.MaxRows,
		MaxWork:           opts.MaxWork,
		MaxBytes:          opts.MaxBytes,
		VectorNamespace:   opts.VectorNamespace,
		ApproximateVector: opts.ApproximateVector,
		VectorEfSearch:    opts.VectorEfSearch,
	})
	if err != nil {
		return QueryResult{}, wrapError(err)
	}
	return convertQueryResult(res), nil
}

// QueryIterContext streams query results via Go's standard iter.Seq2 cursor,
// converting internal engine records into public latticedb types and wrapping errors.
func (s *Stmt) QueryIterContext(ctx context.Context, params map[string]any, opts QueryOptions) iter.Seq2[RowView, error] {
	if s == nil || s.inner == nil {
		return func(yield func(RowView, error) bool) {
			yield(RowView{}, wrapError(ErrDatabaseClosed))
		}
	}
	return func(yield func(RowView, error) bool) {
		var cols []string
		var buf []any
		for rawRow, err := range s.inner.QueryIterContext(ctx, params, engine.QueryOptions{
			MaxRows:           opts.MaxRows,
			MaxWork:           opts.MaxWork,
			MaxBytes:          opts.MaxBytes,
			VectorNamespace:   opts.VectorNamespace,
			ApproximateVector: opts.ApproximateVector,
			VectorEfSearch:    opts.VectorEfSearch,
		}) {
			if err != nil {
				yield(RowView{}, wrapError(err))
				return
			}
			if cols == nil {
				cols = rawRow.Columns()
				buf = make([]any, len(cols))
			}
			for i := range cols {
				buf[i] = convertQueryValue(rawRow.Value(i))
			}
			if !yield(engine.NewRowView(cols, buf), nil) {
				return
			}
		}
	}
}
