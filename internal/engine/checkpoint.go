package engine

import (
	"context"
	"errors"
	"time"

	"github.com/mrchypark/latticedb-go/internal/store"
)

type checkpointGeneration struct {
	graph      *store.GraphState
	nextNodeID uint64
	nextEdgeID uint64
	commitID   uint64
	epoch      uint64
}

func (db *DB) announceCheckpointAttempt() {
	db.checkpointWorkerMu.Lock()
	db.checkpointAttemptEpoch++
	db.checkpointAttemptActive = true
	db.checkpointWorkerMu.Unlock()
}

func (db *DB) finishCheckpointAttempt() {
	db.checkpointWorkerMu.Lock()
	db.checkpointAttemptActive = false
	db.checkpointAttemptCond.Broadcast()
	db.checkpointWorkerMu.Unlock()
}

func (db *DB) waitForCheckpointAttempt() {
	db.checkpointWorkerMu.Lock()
	for db.checkpointAttemptActive {
		db.checkpointAttemptCond.Wait()
	}
	db.checkpointWorkerMu.Unlock()
}

func (db *DB) checkpointAttemptEpochState() uint64 {
	db.checkpointWorkerMu.Lock()
	epoch := db.checkpointAttemptEpoch
	db.checkpointWorkerMu.Unlock()
	return epoch
}

func (db *DB) checkpointAttemptEpochChanged(epoch uint64) bool {
	db.checkpointWorkerMu.Lock()
	changed := db.checkpointAttemptEpoch != epoch
	db.checkpointWorkerMu.Unlock()
	return changed
}

func (db *DB) runBackgroundCheckpoint() {
	if db.memory {
		return
	}
	if db.checkpointPending == nil {
		generation, ok := db.rotateBackgroundCheckpoint()
		if !ok {
			return
		}
		db.checkpointPending = &generation
		db.checkpointInFlight.Store(true)
	}
	generation := *db.checkpointPending
	if db.checkpointPrepared == nil {
		if db.checkpointPrepare != nil {
			if err := db.checkpointPrepare(db.path, generation.graph, generation.nextNodeID, generation.nextEdgeID, generation.commitID); err != nil {
				return
			}
		}
		prepared, err := store.PrepareCheckpointStateFiles(db.files, generation.graph, generation.nextNodeID, generation.nextEdgeID, generation.commitID)
		if err != nil {
			return
		}
		db.checkpointPrepared = prepared
	}

	db.announceCheckpointAttempt()
	if !db.writeMu.TryLock() {
		if db.checkpointTryLockFailed != nil {
			db.checkpointTryLockFailed()
		}
		db.finishCheckpointAttempt()
		return
	}
	defer func() {
		db.writeMu.Unlock()
		db.finishCheckpointAttempt()
	}()
	if db.checkpointPublish != nil {
		db.checkpointPublish()
	}
	if err := db.publishBackgroundCheckpoint(db.checkpointPrepared, generation); err != nil {
		if errors.Is(err, ErrWriteConflict) {
			_ = db.checkpointPrepared.Cleanup()
			db.checkpointPrepared = nil
			db.checkpointPending = nil
			db.checkpointInFlight.Store(false)
			db.requestBackgroundCheckpoint()
		}
		return
	}
	_ = db.checkpointPrepared.Cleanup()
	db.checkpointPrepared = nil
	db.checkpointPending = nil
	db.checkpointInFlight.Store(false)
	if db.checkpointNeeded.Load() {
		db.requestBackgroundCheckpoint()
	}
}

// rotateBackgroundCheckpoint establishes a durable WAL boundary while the
// writer lock is held. Snapshot serialization starts only after this lock is
// released, so commits cannot become stale candidates.
func (db *DB) rotateBackgroundCheckpoint() (checkpointGeneration, bool) {
	db.announceCheckpointAttempt()
	if !db.writeMu.TryLock() {
		if db.checkpointTryLockFailed != nil {
			db.checkpointTryLockFailed()
		}
		db.finishCheckpointAttempt()
		return checkpointGeneration{}, false
	}
	defer func() {
		db.writeMu.Unlock()
		db.finishCheckpointAttempt()
	}()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed || db.readOnly || db.recoveryRequired || db.wal == nil || !db.dirty {
		return checkpointGeneration{}, false
	}
	size, err := db.wal.TailSize()
	if err != nil || size < 0 || uint64(size) < db.walCheckpointThresholdBytes {
		return checkpointGeneration{}, false
	}
	generation := checkpointGeneration{graph: db.graph, nextNodeID: db.nextNodeID, nextEdgeID: db.nextEdgeID, commitID: db.commitID, epoch: db.checkpointPublicationEpoch}
	if err := db.wal.Close(); err != nil {
		db.recoveryRequired = true
		return checkpointGeneration{}, false
	}
	if err := store.RotateWALFiles(db.files, generation.graph.DatabaseID, generation.commitID); err != nil {
		db.recoveryRequired = true
		return checkpointGeneration{}, false
	}
	wal, err := store.OpenWALWriterFiles(db.files, db.fullSync, db.walSync, db.walWrite, db.walTruncate, db.walCleanupSync)
	if err != nil {
		db.recoveryRequired = true
		return checkpointGeneration{}, false
	}
	db.wal = wal
	return generation, true
}

func (db *DB) publishBackgroundCheckpoint(prepared *store.PreparedCheckpoint, generation checkpointGeneration) error {
	db.mu.RLock()
	superseded := db.closed || db.recoveryRequired || db.checkpointPublicationEpoch != generation.epoch
	db.mu.RUnlock()
	if superseded {
		return ErrWriteConflict
	}
	if err := prepared.PublishCheckpointStateFiles(db.files); err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	if err := store.RemoveWALBaseFiles(db.files); err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed || db.readOnly || db.recoveryRequired {
		return ErrDatabaseClosed
	}
	db.dirty = db.graph != generation.graph || db.commitID != generation.commitID
	db.checkpointNeeded.Store(false)
	if db.dirty {
		if size, err := db.wal.TailSize(); err == nil && size >= 0 && uint64(size) >= db.walCheckpointThresholdBytes {
			db.checkpointNeeded.Store(true)
		}
	}
	db.checkpointCount++
	return nil
}

func (db *DB) writeCheckpoint(graph *store.GraphState, nextNodeID, nextEdgeID, commitID uint64) error {
	if db.checkpoint == nil {
		return store.CheckpointGraphStateAndWALFiles(db.files, graph, nextNodeID, nextEdgeID, commitID)
	}
	if err := db.checkpoint(db.path, graph, nextNodeID, nextEdgeID, commitID); err != nil {
		return err
	}
	return store.RewriteWALSnapshotFiles(db.files, graph, nextNodeID, nextEdgeID, commitID)
}

func (db *DB) Checkpoint() error {
	if !db.writeMu.TryLock() {
		return ErrWriteTxActive
	}
	defer func() {
		db.writeMu.Unlock()
		db.requestBackgroundCheckpoint()
	}()
	if db.pages != nil {
		return db.checkpointPages(context.Background())
	}
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrDatabaseClosed
	}
	if db.readOnly {
		db.mu.RUnlock()
		return ErrReadOnly
	}
	if db.recoveryRequired {
		db.mu.RUnlock()
		return ErrRecoveryRequired
	}
	if db.activeTx.Load() != 0 {
		db.mu.RUnlock()
		return ErrTransactionsActive
	}
	db.mu.RUnlock()
	if db.memory {
		return nil
	}
	return db.checkpointWithWriterHeld(nil)
}

// CheckpointContext waits for the writer slot until ctx is canceled. The
// existing Checkpoint method remains nonblocking for compatibility.
func (db *DB) CheckpointContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for !db.writeMu.TryLock() {
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	defer func() {
		db.writeMu.Unlock()
		db.requestBackgroundCheckpoint()
	}()
	if db.pages != nil {
		return db.checkpointPages(ctx)
	}
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrDatabaseClosed
	}
	if db.readOnly {
		db.mu.RUnlock()
		return ErrReadOnly
	}
	if db.recoveryRequired {
		db.mu.RUnlock()
		return ErrRecoveryRequired
	}
	if db.activeTx.Load() != 0 {
		db.mu.RUnlock()
		return ErrTransactionsActive
	}
	if db.memory {
		db.mu.RUnlock()
		return nil
	}
	graph, nextNodeID, nextEdgeID, commitID := db.graph, db.nextNodeID, db.nextEdgeID, db.commitID
	db.mu.RUnlock()
	if db.checkpoint != nil {
		if err := db.checkpoint(db.path, graph, nextNodeID, nextEdgeID, commitID); err != nil {
			return err
		}
	}
	prepared, err := store.PrepareCheckpointFilesContext(ctx, db.files, graph, nextNodeID, nextEdgeID, commitID)
	if err != nil {
		return err
	}
	defer prepared.Cleanup()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Closing the active writer and publishing are one crash-consistent unit;
	// do not honor cancellation after this point.
	db.mu.RLock()
	wal := db.wal
	db.mu.RUnlock()
	if err := wal.Close(); err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	db.mu.Lock()
	db.checkpointPublicationEpoch++
	db.mu.Unlock()
	if db.checkpointContextPublish != nil {
		db.checkpointContextPublish()
	}
	if err := prepared.PublishCheckpointFiles(db.files); err != nil {
		return db.reopenWALAfterCheckpointError(err)
	}
	wal, err = store.OpenWALWriterFiles(db.files, db.fullSync, db.walSync, db.walWrite, db.walTruncate, db.walCleanupSync)
	if err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	db.mu.Lock()
	db.wal = wal
	db.dirty = false
	db.checkpointNeeded.Store(false)
	db.checkpointCount++
	db.mu.Unlock()
	db.saveVectorCache(ctx, graph, commitID)
	return nil
}

func (db *DB) checkpointWithWriterHeld(ctx context.Context) error {
	db.mu.RLock()
	graph, nextNodeID, nextEdgeID, commitID, wal := db.graph, db.nextNodeID, db.nextEdgeID, db.commitID, db.wal
	db.mu.RUnlock()
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if db.checkpoint != nil {
		if err := db.checkpoint(db.path, graph, nextNodeID, nextEdgeID, commitID); err != nil {
			return err
		}
	}
	if err := wal.Close(); err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	db.mu.Lock()
	db.checkpointPublicationEpoch++
	db.mu.Unlock()
	var checkpointErr error
	if db.checkpoint == nil {
		checkpointErr = store.CheckpointGraphStateAndCompactWALFiles(db.files, graph, nextNodeID, nextEdgeID, commitID, db.walCheckpointThresholdBytes)
	} else {
		checkpointErr = store.RewriteWALSnapshotFiles(db.files, graph, nextNodeID, nextEdgeID, commitID)
	}
	if checkpointErr != nil {
		return db.reopenWALAfterCheckpointError(checkpointErr)
	}
	wal, err := store.OpenWALWriterFiles(db.files, db.fullSync, db.walSync, db.walWrite, db.walTruncate, db.walCleanupSync)
	if err != nil {
		db.mu.Lock()
		db.recoveryRequired = true
		db.mu.Unlock()
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.commitID != commitID || db.graph != graph {
		_ = wal.Close()
		db.recoveryRequired = true
		return ErrWriteConflict
	}
	db.wal = wal
	db.dirty = false
	db.checkpointNeeded.Store(false)
	db.checkpointCount++
	db.saveVectorCache(context.Background(), graph, commitID)
	return nil
}

func (db *DB) reopenWALAfterCheckpointError(checkpointErr error) error {
	wal, err := store.OpenWALWriterFiles(db.files, db.fullSync, db.walSync, db.walWrite, db.walTruncate, db.walCleanupSync)
	db.mu.Lock()
	defer db.mu.Unlock()
	if err != nil {
		db.recoveryRequired = true
		return errors.Join(checkpointErr, err)
	}
	db.wal = wal
	return checkpointErr
}
