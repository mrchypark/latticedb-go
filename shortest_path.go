package latticedb

import (
	"context"

	"github.com/mrchypark/latticedb-go/internal/engine"
)

// ShortestPathOptions configures bidirectional BFS shortest path search.
type ShortestPathOptions = engine.ShortestPathOptions

// ShortestPath describes one shortest path between two nodes.
type ShortestPath = engine.ShortestPath

// ShortestPathContext finds the shortest path(s) between fromID and toID using
// bidirectional frontier-balanced BFS.
func (db *DB) ShortestPathContext(ctx context.Context, fromID, toID NodeID, opts ShortestPathOptions) ([]ShortestPath, error) {
	inner, err := db.requireOpen()
	if err != nil {
		return nil, wrapError(err)
	}
	paths, err := inner.ShortestPathContext(ctx, fromID, toID, opts)
	return paths, wrapError(err)
}

// ShortestPathContext finds the shortest path(s) inside this transaction snapshot.
func (tx *Tx) ShortestPathContext(ctx context.Context, fromID, toID NodeID, opts ShortestPathOptions) ([]ShortestPath, error) {
	if err := tx.requireInner(); err != nil {
		return nil, err
	}
	paths, err := tx.inner.ShortestPathContext(ctx, fromID, toID, opts)
	return paths, wrapError(err)
}
