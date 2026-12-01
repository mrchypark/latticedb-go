package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
	results := make([]orderedPageResult, len(callbacks))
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
	if len(tx.orderedChildStages) != 0 || tx.changefeedApplied || tx.constraintsChanged ||
		len(c.upsertNodes)+len(c.deleteNodes)+len(c.upsertEdges)+len(c.deleteEdges)+len(c.upsertFTS)+len(c.deleteFTS)+len(c.appMetadata)+len(c.createNodeIndexes)+len(c.dropNodeIndexes)+len(c.createEdgeIndexes)+len(c.dropEdgeIndexes)+len(c.streamOperations) != 0 || c.streamsChanged {
		return results, errors.New("ordered page commits require a fresh parent transaction")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	if len(callbacks) == 0 {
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
	write, err := db.pages.Begin(true)
	if err != nil {
		db.mu.Unlock()
		return results, err
	}
	if err = write.SetWriteBudget(orderedPageWriteWorkLimit); err != nil {
		db.mu.Unlock()
		_ = write.Rollback()
		return results, err
	}
	page := &store.PageGraph{Tx: write}
	if archive := db.backupArchive; archive != nil && archive.ready {
		err = page.AcknowledgeArchiveOutbox(ctx, archive.head.CommitID)
	}
	db.mu.Unlock()
	defer write.Rollback()
	if err != nil {
		if errors.Is(err, pagestore.ErrWriteLimit) {
			err = fmt.Errorf("%w: %w", ErrResourceLimit, err)
		}
		return results, err
	}
	commits := make([]orderedPageCommit, 0, len(callbacks))
	accepted := make([]int, 0, len(callbacks))
	var catalog store.PageCatalog
	for i, callback := range callbacks {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		if callback == nil {
			results[i].err = errors.New("nil ordered page callback")
			continue
		}
		child, err := tx.beginOrderedChildOverlay()
		if err != nil {
			return results, err
		}
		results[i].evaluated = true
		err = callback(child.tx)
		results[i].err = err
		if ctx.Err() != nil {
			child.reject()
			return results, ctx.Err()
		}
		db.mu.RLock()
		fenced := db.recoveryRequired
		db.mu.RUnlock()
		if fenced {
			child.reject()
			return results, errors.Join(ErrRecoveryRequired, err)
		}
		if err != nil {
			child.reject()
			results[i].err = err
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
		accepted = append(accepted, i)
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
	if err := tx.publishPageCommitLocked(ctx, write, catalog, commits); err != nil {
		return results, err
	}
	for position, i := range accepted {
		results[i].state = orderedPageCommitted
		results[i].commitID = c.baseCommitID + uint64(position) + 1
	}
	settleOrderedPageRejections(results)
	return results, nil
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
