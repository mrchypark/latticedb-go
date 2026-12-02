package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"syscall"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

type orderedPageCommit struct {
	tx    *Tx
	delta store.GraphDelta
}

type orderedPageResult struct {
	state     orderedPageResultState
	err       error  // Child cause, retained even if the group aborts.
	evaluated bool   // The callback was invoked.
	commitID  uint64 // Set only after durable group publication.
}

type orderedPageResultState uint8

// orderedPageWriteWorkLimit admits conservative bbolt mutation work for the
// one physical group transaction. It is not a strict dirty-memory limit.
const orderedPageWriteWorkLimit uint64 = 64 << 20

const (
	orderedPageUnsettled orderedPageResultState = iota
	orderedPageRejected
	orderedPageCommitted
)

// commitOrderedPages runs each child once. The caller must finish the parent
// after this returns. Unsettled results share the returned group error.
func (tx *Tx) commitOrderedPages(ctx context.Context, callbacks []func(*Tx) error, savepointLimit uint64) ([]orderedPageResult, error) {
	return tx.commitOrderedPagesWithRejectionPolicy(ctx, callbacks, savepointLimit, false)
}

// commitOrderedPagesWithRejectionPolicy optionally aborts the physical group
// before another callback can run after a logical rejection.
func (tx *Tx) commitOrderedPagesWithRejectionPolicy(ctx context.Context, callbacks []func(*Tx) error, savepointLimit uint64, stopOnRejection bool) (results []orderedPageResult, groupErr error) {
	items := make([]OrderedUpdateItem, len(callbacks))
	for i, callback := range callbacks {
		items[i].Apply = callback
	}
	return tx.commitOrderedPageItems(ctx, items, savepointLimit, stopOnRejection, false)
}

func (tx *Tx) commitOrderedPageItems(ctx context.Context, items []OrderedUpdateItem, savepointLimit uint64, stopOnRejection, itemAPI bool) (results []orderedPageResult, groupErr error) {
	results = make([]orderedPageResult, len(items))
	if tx == nil || tx.closed || tx.changes == nil {
		return results, ErrInactiveTx
	}
	if err := tx.ensureWritable(); err != nil {
		return results, err
	}
	if !tx.writeLocked {
		return results, errors.New("ordered page commits require the writer lock")
	}
	c := tx.changes
	if len(c.orderedChildStages) != 0 || tx.changefeedApplied || tx.constraintsChanged ||
		len(c.upsertNodes)+len(c.deleteNodes)+len(c.upsertEdges)+len(c.deleteEdges)+len(c.upsertFTS)+len(c.deleteFTS)+len(c.appMetadata)+len(c.createNodeIndexes)+len(c.dropNodeIndexes)+len(c.createEdgeIndexes)+len(c.dropEdgeIndexes)+len(c.streamOperations) != 0 || c.streamsChanged {
		return results, errors.New("ordered page commits require a fresh parent transaction")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	if len(items) == 0 {
		return results, nil
	}
	if savepointLimit == 0 {
		return results, fmt.Errorf("%w: ordered page commits require a savepoint limit", ErrResourceLimit)
	}
	db := tx.db
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return results, ErrDatabaseClosed
	}
	if db.recoveryRequired {
		db.mu.Unlock()
		return results, ErrRecoveryRequired
	}
	if db.pages == nil {
		db.mu.Unlock()
		return results, fmt.Errorf("%w: ordered page commits require page storage", ErrUnsupportedOption)
	}
	if db.commitID != c.baseCommitID {
		db.mu.Unlock()
		return results, ErrWriteConflict
	}
	startNextNodeID, startNextEdgeID := db.nextNodeID, db.nextEdgeID
	startReservedNodeID, startReservedEdgeID := db.reservedNodeID, db.reservedEdgeID
	committed := false
	write, err := db.pages.Begin(true)
	if err != nil {
		db.mu.Unlock()
		return results, err
	}
	if err = write.SetWriteBudget(orderedPageWriteWorkLimit); err != nil {
		db.mu.Unlock()
		rollback := write.Rollback
		if stopOnRejection && db.pageRollback != nil {
			rollback = func() error { return db.pageRollback(write) }
		}
		if rollbackErr := rollback(); stopOnRejection && rollbackErr != nil {
			db.mu.Lock()
			db.recoveryRequired = true
			db.mu.Unlock()
			return results, errors.Join(err, ErrRecoveryRequired, rollbackErr)
		}
		return results, err
	}
	page := &store.PageGraph{Tx: write}
	if archive := db.backupArchive; archive != nil && archive.ready {
		err = page.AcknowledgeArchiveOutbox(ctx, archive.head.CommitID)
	}
	db.mu.Unlock()
	rollback := write.Rollback
	if stopOnRejection && db.pageRollback != nil {
		rollback = func() error { return db.pageRollback(write) }
	}
	rollbackMayBeClosed := false
	defer func() {
		rollbackErr := rollback()
		if !committed {
			db.mu.Lock()
			fenced := db.recoveryRequired
			db.nextNodeID = startNextNodeID
			db.nextEdgeID = startNextEdgeID
			restoreReservation := !fenced && (db.reservedNodeID != startReservedNodeID || db.reservedEdgeID != startReservedEdgeID)
			if restoreReservation {
				db.reservedNodeID = startReservedNodeID
				db.reservedEdgeID = startReservedEdgeID
			}
			db.mu.Unlock()
			if restoreReservation {
				if reserveErr := db.reserveIDsToDisk(db.graph.DatabaseID, startReservedNodeID, startReservedEdgeID); reserveErr != nil {
					db.mu.Lock()
					db.recoveryRequired = true
					db.mu.Unlock()
					groupErr = errors.Join(groupErr, ErrRecoveryRequired, reserveErr)
				}
			}
		}
		if stopOnRejection && rollbackErr != nil && !(rollbackMayBeClosed && errors.Is(rollbackErr, pagestore.ErrClosed)) {
			db.mu.Lock()
			db.recoveryRequired = true
			db.mu.Unlock()
			groupErr = errors.Join(groupErr, ErrRecoveryRequired, rollbackErr)
		}
	}()
	if err != nil {
		if errors.Is(err, pagestore.ErrWriteLimit) {
			err = fmt.Errorf("%w: %w", ErrResourceLimit, err)
		}
		return results, err
	}
	commits := make([]orderedPageCommit, 0, len(items))
	type acceptedItem struct {
		index    int
		commitID uint64
	}
	accepted := make([]acceptedItem, 0, len(items))
	var catalog store.PageCatalog
	reject := func(cause error) error {
		if !stopOnRejection {
			return nil
		}
		rollbackMayBeClosed = true
		if rollbackErr := rollback(); rollbackErr != nil {
			db.mu.Lock()
			db.recoveryRequired = true
			db.mu.Unlock()
			return errors.Join(ErrRecoveryRequired, rollbackErr)
		}
		// Keep the item cause in its result. Wrapping it here could conflate an
		// application error with a physical commit outcome or recovery error.
		return fmt.Errorf("%w: %v", ErrOrderedUpdateRejected, cause)
	}
	handleRejection := func(item OrderedUpdateItem, cause error) error {
		if item.OnReject == nil {
			if itemAPI {
				return reject(fmt.Errorf("apply rejection: %v", cause))
			}
			return reject(cause)
		}
		child, err := tx.beginOrderedChildOverlay()
		if err != nil {
			return err
		}
		defer child.reject()
		err = item.OnReject(child.tx, cause)
		cancelErr := ctx.Err()
		db.mu.RLock()
		fenced := db.recoveryRequired
		db.mu.RUnlock()
		if fenced {
			return errors.Join(ErrRecoveryRequired, cancelErr)
		}
		if cancelErr != nil {
			return cancelErr
		}
		if err != nil {
			return reject(fmt.Errorf("rejection handler callback: %v", err))
		}
		if err = child.tx.validateGraphConstraints(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if orderedDeterministicHandlerError(err) {
				return reject(fmt.Errorf("rejection handler validation: %v", err))
			}
			return fmt.Errorf("rejection handler validation: %w", orderedSafeGroupCause(err))
		}
		logical := *child.tx
		logical.changefeedApplied = false
		delta, err := logical.preparePageCommit()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if orderedDeterministicHandlerError(err) {
				return reject(fmt.Errorf("rejection handler preparation: %v", err))
			}
			return fmt.Errorf("rejection handler preparation: %w", orderedSafeGroupCause(err))
		}
		if uint64(len(commits)) >= ^uint64(0)-c.baseCommitID {
			return errors.New("commit id space exhausted")
		}
		sp, err := write.BeginSavepoint(savepointLimit)
		if err != nil {
			if orderedDeterministicHandlerError(err) {
				return reject(fmt.Errorf("rejection handler savepoint: %v", err))
			}
			return fmt.Errorf("rejection handler savepoint: %w", orderedSafeGroupCause(err))
		}
		db.mu.Lock()
		nextCatalog, err := logical.applyPageCommit(ctx, page, delta, c.baseCommitID+uint64(len(commits))+1)
		db.mu.Unlock()
		if err != nil || ctx.Err() != nil {
			if rollbackErr := sp.Rollback(); rollbackErr != nil {
				return errors.Join(orderedSafeGroupCause(err), fmt.Errorf("rejection handler savepoint rollback: %w", orderedSafeGroupCause(rollbackErr)))
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if orderedDeterministicHandlerError(err) {
				return reject(fmt.Errorf("rejection handler application: %v", err))
			}
			return fmt.Errorf("rejection handler application: %w", orderedSafeGroupCause(err))
		}
		if err = child.accept(ctx); err != nil {
			if rollbackErr := sp.Rollback(); rollbackErr != nil {
				return errors.Join(orderedSafeGroupCause(err), fmt.Errorf("rejection handler savepoint rollback: %w", orderedSafeGroupCause(rollbackErr)))
			}
			return orderedSafeGroupCause(err)
		}
		if err = sp.Commit(); err != nil {
			return fmt.Errorf("rejection handler savepoint commit: %w", orderedSafeGroupCause(err))
		}
		catalog = nextCatalog
		commits = append(commits, orderedPageCommit{tx: &logical, delta: delta})
		return nil
	}
	for i, item := range items {
		callback := item.Apply
		rejectItem := func(cause error) error {
			err := handleRejection(item, cause)
			if itemAPI && errors.Is(err, ErrOrderedUpdateRejected) {
				return fmt.Errorf("ordered item %d: %w", i, err)
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return results, err
		}
		if callback == nil {
			results[i].err = errors.New("nil ordered page callback")
			if err := rejectItem(results[i].err); err != nil {
				return results, err
			}
			continue
		}
		child, err := tx.beginOrderedChildOverlay()
		if err != nil {
			return results, err
		}
		results[i].evaluated = true
		err = callback(child.tx)
		results[i].err = err
		cancelErr := ctx.Err()
		db.mu.RLock()
		fenced := db.recoveryRequired
		db.mu.RUnlock()
		if fenced {
			child.reject()
			return results, errors.Join(ErrRecoveryRequired, cancelErr)
		}
		if cancelErr != nil {
			child.reject()
			return results, cancelErr
		}
		if err != nil {
			child.reject()
			results[i].err = err
			if err := rejectItem(err); err != nil {
				return results, err
			}
			continue
		}
		err = child.tx.validateGraphConstraints(ctx)
		results[i].err = err
		if ctx.Err() != nil {
			child.reject()
			return results, ctx.Err()
		}
		if err != nil {
			child.reject()
			if errors.Is(err, store.ErrConstraintViolation) || errors.Is(err, ErrResourceLimit) {
				results[i].err = err
				if err := rejectItem(err); err != nil {
					return results, err
				}
				continue
			}
			return results, err
		}
		logical := *child.tx
		logical.changefeedApplied = false
		delta, err := logical.preparePageCommit()
		results[i].err = err
		if ctx.Err() != nil {
			child.reject()
			return results, ctx.Err()
		}
		if err != nil {
			child.reject()
			if errors.Is(err, ErrResourceLimit) || errors.Is(err, ErrInvalidArgument) || errors.Is(err, store.ErrConstraintViolation) {
				results[i].err = err
				if err := rejectItem(err); err != nil {
					return results, err
				}
				continue
			}
			return results, err
		}
		if uint64(len(commits)) >= ^uint64(0)-c.baseCommitID {
			child.reject()
			return results, errors.New("commit id space exhausted")
		}
		sp, err := write.BeginSavepoint(savepointLimit)
		if err != nil {
			child.reject()
			if errors.Is(err, pagestore.ErrSavepointLimit) || errors.Is(err, pagestore.ErrWriteLimit) {
				results[i].err = fmt.Errorf("%w: %w", ErrResourceLimit, err)
				if err := rejectItem(results[i].err); err != nil {
					return results, err
				}
				continue
			}
			return results, err
		}
		db.mu.Lock()
		nextCatalog, err := logical.applyPageCommit(ctx, page, delta, c.baseCommitID+uint64(len(commits))+1)
		db.mu.Unlock()
		results[i].err = err
		if err != nil || ctx.Err() != nil {
			rollbackErr := sp.Rollback()
			child.reject()
			if rollbackErr != nil {
				return results, errors.Join(err, rollbackErr)
			}
			if ctx.Err() != nil {
				return results, ctx.Err()
			}
			if errors.Is(err, pagestore.ErrSavepointLimit) || errors.Is(err, pagestore.ErrWriteLimit) {
				err = fmt.Errorf("%w: %w", ErrResourceLimit, err)
			}
			if errors.Is(err, ErrResourceLimit) || errors.Is(err, ErrInvalidArgument) || errors.Is(err, store.ErrConstraintViolation) {
				results[i].err = err
				if err := rejectItem(err); err != nil {
					return results, err
				}
				continue
			}
			return results, err
		}
		if err = child.accept(ctx); err != nil {
			_ = sp.Rollback()
			child.reject()
			return results, err
		}
		if err = sp.Commit(); err != nil {
			return results, err
		}
		catalog = nextCatalog
		commits = append(commits, orderedPageCommit{tx: &logical, delta: delta})
		accepted = append(accepted, acceptedItem{index: i, commitID: c.baseCommitID + uint64(len(commits))})
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	if len(commits) == 0 {
		settleOrderedPageRejections(results)
		return results, nil
	}
	if len(commits) > 1 && db.backupArchive != nil {
		firstCommitID := c.baseCommitID + 1
		lastCommitID := c.baseCommitID + uint64(len(commits))
		if err := page.MarkArchiveOutboxGroup(firstCommitID, lastCommitID); err != nil {
			if errors.Is(err, pagestore.ErrWriteLimit) {
				err = fmt.Errorf("%w: %w", ErrResourceLimit, err)
			}
			return results, err
		}
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return results, ErrDatabaseClosed
	}
	if db.recoveryRequired {
		return results, ErrRecoveryRequired
	}
	if db.commitID != c.baseCommitID {
		return results, ErrWriteConflict
	}
	rollbackMayBeClosed = true
	if err := tx.publishPageCommitLocked(ctx, write, catalog, commits); err != nil {
		return results, err
	}
	committed = true
	for _, item := range accepted {
		results[item.index].state = orderedPageCommitted
		results[item.index].commitID = item.commitID
	}
	settleOrderedPageRejections(results)
	return results, nil
}

func orderedItemFatalError(err error) error {
	if fatal := orderedIOOrCancelError(err); fatal != nil {
		return fatal
	}
	if errors.Is(err, ErrRecoveryRequired) || errors.Is(err, ErrCommitOutcomeUnknown) {
		return orderedSafeGroupCause(err)
	}
	return nil
}

func orderedIOOrCancelError(err error) error {
	if errors.Is(err, context.Canceled) {
		return orderedSafeGroupCause(err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return orderedSafeGroupCause(err)
	}
	var pathErr *os.PathError
	var systemErr syscall.Errno
	if errors.As(err, &pathErr) || errors.As(err, &systemErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, io.ErrShortWrite) || errors.Is(err, io.ErrNoProgress) || errors.Is(err, pagestore.ErrClosed) {
		return orderedSafeGroupCause(err)
	}
	return nil
}

func orderedDeterministicHandlerError(err error) bool {
	if orderedItemFatalError(err) != nil {
		return false
	}
	return errors.Is(err, ErrResourceLimit) || errors.Is(err, ErrInvalidArgument) ||
		errors.Is(err, store.ErrConstraintViolation) || errors.Is(err, pagestore.ErrSavepointLimit) || errors.Is(err, pagestore.ErrWriteLimit)
}

// orderedSafeError hides only the reserved abort sentinel from errors.Is.
// The original error remains in the item result when it came from Apply.
type orderedSafeError struct{ cause error }

func (err orderedSafeError) Error() string { return err.cause.Error() }
func (err orderedSafeError) Is(target error) bool {
	return target != ErrOrderedUpdateRejected && errors.Is(err.cause, target)
}
func (err orderedSafeError) As(target any) bool { return errors.As(err.cause, target) }

func orderedSafeGroupCause(err error) error {
	if errors.Is(err, ErrOrderedUpdateRejected) {
		return orderedSafeError{cause: err}
	}
	return err
}

func settleOrderedPageRejections(results []orderedPageResult) {
	for i := range results {
		if results[i].err != nil {
			results[i].state = orderedPageRejected
		}
	}
}

// preparePageCommit builds one logical delta and updates its snapshot size.
func (tx *Tx) preparePageCommit() (store.GraphDelta, error) {
	if !tx.changefeedApplied {
		base := store.CloneGraphStateShallow(tx.base)
		for _, ids := range []map[uint64]struct{}{tx.changes.upsertNodes, tx.changes.deleteNodes} {
			for id := range ids {
				old, err := tx.base.ReadNode(id)
				if err != nil {
					return store.GraphDelta{}, err
				}
				if old != nil {
					base.Nodes.CloneShardOnce(id)
					base.Nodes.Set(id, old)
				}
			}
		}
		for _, ids := range []map[uint64]struct{}{tx.changes.upsertEdges, tx.changes.deleteEdges} {
			for id := range ids {
				old, err := tx.base.ReadEdge(id)
				if err != nil {
					return store.GraphDelta{}, err
				}
				if old != nil {
					base.Edges.CloneShardOnce(id)
					base.Edges.Set(id, old)
				}
			}
		}
		for _, ids := range []map[uint64]struct{}{tx.changes.upsertFTS, tx.changes.deleteFTS} {
			for id := range ids {
				old, err := tx.base.ReadFTS(id)
				if err != nil {
					return store.GraphDelta{}, err
				}
				if old != nil {
					base.FTS.CloneShardOnce(id)
					base.FTS.Set(id, old)
				}
			}
		}
		tx.base = base
		if err := tx.appendChangefeed(); err != nil {
			return store.GraphDelta{}, err
		}
		tx.changefeedApplied = true
	}
	delta := store.GraphDelta{
		UpsertNodes: mapKeys(tx.changes.upsertNodes), DeleteNodes: mapKeys(tx.changes.deleteNodes),
		UpsertEdges: mapKeys(tx.changes.upsertEdges), DeleteEdges: mapKeys(tx.changes.deleteEdges),
		UpsertFTS: mapKeys(tx.changes.upsertFTS), DeleteFTS: mapKeys(tx.changes.deleteFTS),
		AppMetadata:       persistedAppMetadataChanges(tx.changes.appMetadata),
		CreateNodeIndexes: propertyIndexKeys(tx.changes.createNodeIndexes), DropNodeIndexes: propertyIndexKeys(tx.changes.dropNodeIndexes),
		CreateEdgeIndexes: propertyIndexKeys(tx.changes.createEdgeIndexes), DropEdgeIndexes: propertyIndexKeys(tx.changes.dropEdgeIndexes),
		NodePropertyKeys: propertyKeyDeltas(tx.changes.upsertNodes, tx.changes.nodePropertyKeys), EdgePropertyKeys: propertyKeyDeltas(tx.changes.upsertEdges, tx.changes.edgePropertyKeys),
		StreamsChanged: tx.changes.streamsChanged, StreamOperations: tx.changes.streamOperations,
	}
	size, err := store.ApplyDeltaSnapshotBytes(tx.base, tx.graph, delta)
	if err != nil {
		return store.GraphDelta{}, err
	}
	if limit := tx.db.maxDatabaseSnapshotBytes; limit != 0 && size > limit {
		return store.GraphDelta{}, fmt.Errorf("%w: database snapshot requires %d bytes, limit is %d", ErrResourceLimit, size, limit)
	}
	tx.graph.SnapshotBytes = size
	return delta, nil
}

// applyPageCommit applies one logical delta to the caller's page transaction.
// The caller must roll back the transaction or its savepoint on failure.
func (tx *Tx) applyPageCommit(ctx context.Context, page *store.PageGraph, delta store.GraphDelta, commitID uint64) (store.PageCatalog, error) {
	db := tx.db
	if len(delta.UpsertNodes) != 0 || len(delta.DeleteNodes) != 0 {
		if db.disableVectorIndex {
			lifecycleBudget := &directSearchBudget{ctx: ctx, maxWork: db.vectorIndexBuildMaxWork, maxBytes: db.vectorIndexBuildMaxLogicalBytes}
			lifecycleStage := &pageVectorBuildBudget{maxStagedBytes: db.vectorIndexBuildMaxLogicalBytes}
			if err := invalidatePageVectorIndexesBudget(ctx, page, nil, lifecycleBudget, lifecycleStage); err != nil {
				return store.PageCatalog{}, err
			}
		} else if db.enableVector {
			ids := append(slices.Clone(delta.UpsertNodes), delta.DeleteNodes...)
			slices.Sort(ids)
			ids = slices.Compact(ids)
			budget := &directSearchBudget{ctx: ctx, maxWork: db.vectorIndexBuildMaxWork, maxBytes: db.vectorIndexBuildMaxLogicalBytes, annVisitedLimit: ^uint64(0)}
			if err := applyPageVectorChanges(ctx, page, tx.base, tx.graph, ids, budget); err != nil {
				return store.PageCatalog{}, err
			}
		}
	}
	ftsBudget := &ftsIndexBudget{maxWork: db.derivedIndexBuildMaxWork, maxBytes: db.derivedIndexBuildMaxLogicalBytes}
	ftsCtx := store.WithFTSMaintenanceBudget(ctx, ftsBudget)
	catalog, _, err := page.PageCommit(ftsCtx, tx.graph, db.nextNodeID, db.nextEdgeID, commitID, delta, db.backupArchive != nil)
	if err != nil {
		if errors.Is(err, store.ErrLoadResourceLimit) {
			return store.PageCatalog{}, fmt.Errorf("%w: %w", ErrResourceLimit, err)
		}
		return store.PageCatalog{}, err
	}
	if err = applyPageFTSIndexDelta(ftsCtx, page, tx.base, tx.graph, delta, db.derivedIndexBuildMaxWork, db.derivedIndexBuildMaxLogicalBytes); err != nil {
		return store.PageCatalog{}, err
	}
	if err = page.MarkSearchIndexesCurrent(catalog.History); err != nil {
		return store.PageCatalog{}, err
	}

	return catalog, nil
}
