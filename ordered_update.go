package latticedb

import (
	"context"
	"fmt"

	"github.com/mrchypark/latticedb-go/internal/engine"
)

// MaxOrderedUpdateItems is the maximum number of callbacks in one group.
const MaxOrderedUpdateItems = engine.MaxOrderedUpdateItems

// OrderedUpdateSavepointBytes bounds the savepoint journal for a group.
const OrderedUpdateSavepointBytes = engine.OrderedUpdateSavepointBytes

// OrderedUpdateOutcome describes the durable outcome of one callback.
type OrderedUpdateOutcome = engine.OrderedUpdateOutcome

const (
	// OrderedUpdateUnsettled means no durable outcome was established for the item.
	OrderedUpdateUnsettled = engine.OrderedUpdateUnsettled
	// OrderedUpdateRejected means the item did not commit.
	OrderedUpdateRejected = engine.OrderedUpdateRejected
	// OrderedUpdateCommitted means the item committed and its group was published.
	OrderedUpdateCommitted = engine.OrderedUpdateCommitted
)

// OrderedUpdateResult contains one callback's outcome. Evaluated reports whether
// the callback ran. CommitID is nonzero only for a committed item. Err retains
// the item's cause even when a group error leaves its outcome unsettled.
type OrderedUpdateResult = engine.OrderedUpdateResult

// OrderedUpdateContext runs up to MaxOrderedUpdateItems callbacks in order on a
// page-backed database. Each accepted callback sees earlier accepted changes.
// A rejected callback does not change the state seen by later callbacks. The
// accepted changes share one physical commit and use a bounded savepoint journal.
// A nil callback is rejected. The returned group error describes a failure to
// settle the group; on such a failure all item outcomes are unsettled.
//
// Cancellation observed before physical commit aborts the group. Cancellation
// does not interrupt a running callback, and a commit already started may succeed.
// A callback panic aborts the group and propagates to the caller. Callbacks run
// once, without retries. External side effects cannot be rolled back; do not
// retain the transaction or start another write on this database in a callback.
func (db *DB) OrderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	if len(callbacks) > MaxOrderedUpdateItems {
		return nil, wrapError(fmt.Errorf("%w: ordered update exceeds %d items", ErrResourceLimit, MaxOrderedUpdateItems))
	}
	inner, err := db.requireOpen()
	if err != nil {
		return make([]OrderedUpdateResult, len(callbacks)), wrapError(err)
	}
	wrapped := make([]func(*engine.Tx) error, len(callbacks))
	for i, callback := range callbacks {
		if callback != nil {
			wrapped[i] = func(tx *engine.Tx) error { return callback(&Tx{inner: tx}) }
		}
	}
	results, err := inner.OrderedUpdateContext(ctx, wrapped)
	return results, wrapError(err)
}

// OrderedUpdate is OrderedUpdateContext with a background context.
func (db *DB) OrderedUpdate(callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.OrderedUpdateContext(context.Background(), callbacks)
}
