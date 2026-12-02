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

// ErrOrderedUpdateRejected means a stop-on-rejection group was rolled back
// before entering the physical commit. The item error remains diagnostic.
var ErrOrderedUpdateRejected = engine.ErrOrderedUpdateRejected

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

// OrderedUpdateItem describes an ordered mutation and an optional transactional
// rejection handler. OnReject receives the rejected item's diagnostic cause.
type OrderedUpdateItem struct {
	Apply    func(*Tx) error
	OnReject func(*Tx, error) error
}

// OrderedUpdateItemsContext executes items in order. If an item is rejected,
// OnReject runs once in a fresh transaction that sees accepted predecessors
// and none of the rejected item's changes. A fully accepted handler is visible
// to the next item and becomes durable only with the group's physical commit.
// If OnReject is nil or fails, the group aborts before the next item. Handler
// failure includes validation or storage preparation after it returns nil.
//
// The application owns receipt identity and must not overwrite a canonical
// receipt for a duplicate request. Handler effects consume a logical commit ID;
// a rejected item's result keeps CommitID zero. A successful call containing
// only rejected items can therefore still commit handler effects. Callbacks and
// handlers run at most once per call and must not publish external side effects
// or start another write on this database. A panic aborts the group and
// propagates to the caller. Resource exhaustion can prevent a receipt from
// fitting; it does not guarantee forward progress.
//
// A group error leaves every result unsettled. In particular,
// ErrCommitOutcomeUnknown requires reopening and reconciling receipts before
// retrying. Cancellation does not interrupt an in-flight callback.
func (db *DB) OrderedUpdateItemsContext(ctx context.Context, items []OrderedUpdateItem) ([]OrderedUpdateResult, error) {
	if len(items) > MaxOrderedUpdateItems {
		return nil, wrapError(fmt.Errorf("%w: ordered update exceeds %d items", ErrResourceLimit, MaxOrderedUpdateItems))
	}
	inner, err := db.requireOpen()
	if err != nil {
		return make([]OrderedUpdateResult, len(items)), wrapError(err)
	}
	wrapped := make([]engine.OrderedUpdateItem, len(items))
	for i, item := range items {
		if item.Apply != nil {
			wrapped[i].Apply = func(tx *engine.Tx) error { return item.Apply(&Tx{inner: tx}) }
		}
		if item.OnReject != nil {
			wrapped[i].OnReject = func(tx *engine.Tx, cause error) error { return item.OnReject(&Tx{inner: tx}, cause) }
		}
	}
	results, err := inner.OrderedUpdateItemsContext(ctx, wrapped)
	return results, wrapError(err)
}

// OrderedUpdateItems is the background-context form of OrderedUpdateItemsContext.
func (db *DB) OrderedUpdateItems(items []OrderedUpdateItem) ([]OrderedUpdateResult, error) {
	return db.OrderedUpdateItemsContext(context.Background(), items)
}

// OrderedUpdateContext runs up to MaxOrderedUpdateItems callbacks in order on a
// page-backed database. Each accepted callback sees earlier accepted changes.
// A rejected callback does not change the state seen by later callbacks. The
// accepted changes share one physical commit and use a bounded savepoint journal.
// A nil callback is rejected. The returned group error describes a failure to
// settle the group; on such a failure all item outcomes are unsettled.
// A rejection can occur after a callback returns nil, and a later callback can
// run and commit before the caller receives the results. Callers that must
// process each rejection before the next item should use
// OrderedUpdateStopOnRejectionContext.
//
// Cancellation observed before physical commit aborts the group. Cancellation
// does not interrupt a running callback, and a commit already started may succeed.
// A callback panic aborts the group and propagates to the caller. Callbacks run
// once, without retries. External side effects cannot be rolled back; do not
// retain the transaction or start another write on this database in a callback.
func (db *DB) OrderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.orderedUpdateContext(ctx, callbacks, false)
}

// OrderedUpdateStopOnRejectionContext stops at the first rejected item and
// rolls back the entire group before any physical commit. On
// ErrOrderedUpdateRejected, all results are unsettled, the remaining callbacks
// did not run, and the item's Err is diagnostic against the provisional prefix.
// Node and edge ID reservations can still leave gaps, as with a rolled-back Update.
// The caller must re-evaluate that prefix and rejection before recording a
// durable receipt. Resource-limit errors can depend on the group's cumulative
// budget and are not necessarily deterministic command rejections. Other
// errors, especially ErrCommitOutcomeUnknown, do not establish that the group
// was rolled back. A rollback failure returns ErrRecoveryRequired instead.
func (db *DB) OrderedUpdateStopOnRejectionContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.orderedUpdateContext(ctx, callbacks, true)
}

// OrderedUpdateStopOnRejection is the background-context form.
func (db *DB) OrderedUpdateStopOnRejection(callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.OrderedUpdateStopOnRejectionContext(context.Background(), callbacks)
}

func (db *DB) orderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error, stopOnRejection bool) ([]OrderedUpdateResult, error) {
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
	var results []OrderedUpdateResult
	if stopOnRejection {
		results, err = inner.OrderedUpdateStopOnRejectionContext(ctx, wrapped)
	} else {
		results, err = inner.OrderedUpdateContext(ctx, wrapped)
	}
	return results, wrapError(err)
}

// OrderedUpdate is OrderedUpdateContext with a background context.
func (db *DB) OrderedUpdate(callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.OrderedUpdateContext(context.Background(), callbacks)
}
