package engine

import (
	"context"
	"errors"
	"fmt"
)

const MaxOrderedUpdateItems = 32
const OrderedUpdateSavepointBytes uint64 = 16 << 20

var ErrOrderedUpdateRejected = errors.New("ordered update aborted on rejection")

type OrderedUpdateOutcome uint8

const (
	OrderedUpdateUnsettled OrderedUpdateOutcome = iota
	OrderedUpdateRejected
	OrderedUpdateCommitted
)

type OrderedUpdateResult struct {
	Evaluated bool
	Outcome   OrderedUpdateOutcome
	CommitID  uint64
	Err       error
}

// OrderedUpdateItem applies one command and may record a rejection atomically.
type OrderedUpdateItem struct {
	Apply    func(*Tx) error
	OnReject func(*Tx, error) error
}

// OrderedUpdateItemsContext executes each item once in order. A rejection
// handler runs on a fresh child after the rejected child has been discarded.
// A nil handler or a failed handler aborts the group. Handler commits consume
// logical commit IDs, but rejected results do not expose those IDs. A verified
// rejection abort identifies the zero-based item index in its error message.
func (db *DB) OrderedUpdateItemsContext(ctx context.Context, items []OrderedUpdateItem) ([]OrderedUpdateResult, error) {
	return db.runOrderedUpdateItemsContext(ctx, items, true, true)
}

func (db *DB) OrderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.orderedUpdateContext(ctx, callbacks, false)
}

func (db *DB) OrderedUpdateStopOnRejectionContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	return db.orderedUpdateContext(ctx, callbacks, true)
}

func (db *DB) orderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error, stopOnRejection bool) ([]OrderedUpdateResult, error) {
	if len(callbacks) > MaxOrderedUpdateItems {
		return nil, fmt.Errorf("%w: ordered update exceeds %d items", ErrResourceLimit, MaxOrderedUpdateItems)
	}
	items := make([]OrderedUpdateItem, len(callbacks))
	for i, callback := range callbacks {
		items[i].Apply = callback
	}
	return db.runOrderedUpdateItemsContext(ctx, items, stopOnRejection, false)
}

func (db *DB) runOrderedUpdateItemsContext(ctx context.Context, items []OrderedUpdateItem, stopOnRejection, itemAPI bool) ([]OrderedUpdateResult, error) {
	if len(items) > MaxOrderedUpdateItems {
		return nil, fmt.Errorf("%w: ordered update exceeds %d items", ErrResourceLimit, MaxOrderedUpdateItems)
	}
	results := make([]OrderedUpdateResult, len(items))
	if db == nil {
		return results, ErrDatabaseClosed
	}
	db.mu.RLock()
	closed, supported := db.closed, db.pages != nil
	db.mu.RUnlock()
	if closed {
		return results, ErrDatabaseClosed
	}
	if !supported {
		return results, fmt.Errorf("%w: ordered update requires page storage", ErrUnsupportedOption)
	}
	tx, err := db.BeginWriteContext(ctx)
	if err != nil {
		return results, err
	}
	defer tx.rollbackInternal()
	internal, groupErr := tx.commitOrderedPageItems(ctx, items, OrderedUpdateSavepointBytes, stopOnRejection, itemAPI)
	for i, result := range internal {
		outcome := OrderedUpdateUnsettled
		switch result.state {
		case orderedPageRejected:
			outcome = OrderedUpdateRejected
		case orderedPageCommitted:
			outcome = OrderedUpdateCommitted
		}
		results[i] = OrderedUpdateResult{Evaluated: result.evaluated, Outcome: outcome, CommitID: result.commitID, Err: result.err}
	}
	return results, groupErr
}
