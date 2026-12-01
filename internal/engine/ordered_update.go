package engine

import (
	"context"
	"fmt"
)

const MaxOrderedUpdateItems = 32
const OrderedUpdateSavepointBytes uint64 = 16 << 20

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

func (db *DB) OrderedUpdateContext(ctx context.Context, callbacks []func(*Tx) error) ([]OrderedUpdateResult, error) {
	if len(callbacks) > MaxOrderedUpdateItems {
		return nil, fmt.Errorf("%w: ordered update exceeds %d items", ErrResourceLimit, MaxOrderedUpdateItems)
	}
	results := make([]OrderedUpdateResult, len(callbacks))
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
	internal, groupErr := tx.commitOrderedPages(ctx, callbacks, OrderedUpdateSavepointBytes)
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
