package engine

import (
	"context"
	"fmt"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// orderedChildOverlay is one logical write staged against a page-backed parent
// transaction. It owns no database lock or physical page transaction.
//
// The parent must accept or reject each child before it starts the next child.
// This is only staging. It does not create a page savepoint, commit page data,
// or provide durability. PageBase remains shared and must stay read-only here.
type orderedChildOverlay struct {
	parent *Tx
	tx     *Tx
}

// orderedChildStage retains the immutable inputs required to apply one
// accepted logical transaction later. In particular, preparePageCommit must
// not overwrite base before vector, FTS, and conflict checks consume it.
type orderedChildStage struct {
	base               *store.GraphState
	graph              *store.GraphState
	changes            *txChanges
	constraintsChanged bool
}

func (tx *Tx) beginOrderedChildOverlay() (*orderedChildOverlay, error) {
	if tx == nil || tx.closed {
		return nil, ErrInactiveTx
	}
	if err := tx.ensureWritable(); err != nil {
		return nil, err
	}
	if tx.db.pages == nil {
		return nil, fmt.Errorf("%w: ordered child overlays require page storage", ErrUnsupportedOption)
	}
	if tx.changes == nil {
		return nil, ErrInactiveTx
	}
	child := *tx
	child.managed = true
	child.writeLocked = false
	child.generationLease = nil
	child.queryBudget = nil
	child.constraintBudget = nil
	child.base = tx.graph
	child.graph = store.CloneGraphStateShallow(tx.graph)
	child.graph.AppMetadata = tx.graph.AppMetadata.Fork()
	child.changes = newTxChanges(tx.changes.baseCommitID)
	child.queryIndexOverlay = tx.changes
	child.queryIndexOverlays = tx.queryIndexOverlays
	child.orderedChildStages = nil
	return &orderedChildOverlay{parent: tx, tx: &child}, nil
}

func (child *orderedChildOverlay) accept(ctx context.Context) error {
	if child == nil || child.tx == nil || child.parent == nil || child.tx.closed {
		return ErrInactiveTx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if child.parent.closed || child.tx.base != child.parent.graph {
		return ErrWriteConflict
	}
	stage := &orderedChildStage{
		base:               child.tx.base,
		graph:              child.tx.graph,
		changes:            child.tx.changes,
		constraintsChanged: child.tx.constraintsChanged,
	}
	child.parent.constraintsChanged = child.parent.constraintsChanged || stage.constraintsChanged
	child.parent.graph = child.tx.graph
	child.parent.orderedChildStages = append(child.parent.orderedChildStages, stage)
	child.parent.queryIndexOverlays = append(child.parent.queryIndexOverlays, stage.changes)
	child.discard()
	return nil
}

func (child *orderedChildOverlay) reject() {
	if child != nil {
		child.discard()
	}
}

func (child *orderedChildOverlay) discard() {
	if child.tx == nil {
		return
	}
	child.tx.closed = true
	child.tx.graph, child.tx.base, child.tx.changes = nil, nil, nil
	child.tx = nil
}
