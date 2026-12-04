package engine

func (db *DB) startCheckpointWorker() {
	db.checkpointWake = make(chan struct{}, 1)
	db.checkpointStop = make(chan struct{})
	db.checkpointDone = make(chan struct{})
	started := make(chan struct{})
	go func() {
		close(started)
		db.checkpointWorker()
	}()
	<-started
}

func (db *DB) stopCheckpointWorker() {
	if db.checkpointDone == nil {
		return
	}
	db.checkpointStopOnce.Do(func() { close(db.checkpointStop) })
	<-db.checkpointDone
}

func (db *DB) clearCheckpointState() {
	if db.checkpointPrepared != nil {
		_ = db.checkpointPrepared.Cleanup()
		db.checkpointPrepared = nil
	}
	db.checkpointPending = nil
	db.checkpointInFlight.Store(false)
}

func (db *DB) requestBackgroundCheckpoint() {
	if db.checkpointWake == nil {
		return
	}
	db.mu.RLock()
	if db.closed || db.readOnly || db.recoveryRequired {
		db.mu.RUnlock()
		return
	}
	var size int64
	var err error
	var threshold uint64
	pending := false
	if db.memory {
		if !db.adjacencyMaintenanceNeeded.Load() {
			db.mu.RUnlock()
			return
		}
	} else {
		if db.wal == nil || (!db.dirty && !db.adjacencyMaintenanceNeeded.Load()) {
			db.mu.RUnlock()
			return
		}
		size, err = db.wal.TailSize()
		threshold = db.walCheckpointThresholdBytes
		pending = db.checkpointInFlight.Load()
	}
	db.mu.RUnlock()
	if !db.memory && !db.adjacencyMaintenanceNeeded.Load() && !pending && (err != nil || size < 0 || uint64(size) < threshold) {
		return
	}
	db.checkpointWorkerMu.Lock()
	select {
	case <-db.checkpointStop:
		db.checkpointWorkerMu.Unlock()
		return
	default:
	}
	if db.checkpointQueued {
		db.checkpointWorkerMu.Unlock()
		return
	}
	db.checkpointQueued = true
	select {
	case db.checkpointWake <- struct{}{}:
	default:
	}
	db.checkpointWorkerMu.Unlock()
}

func (db *DB) checkpointWorker() {
	defer close(db.checkpointDone)
	for {
		select {
		case <-db.checkpointStop:
			return
		case <-db.checkpointWake:
			db.checkpointWorkerMu.Lock()
			db.checkpointQueued = false
			db.checkpointWorkerMu.Unlock()
			select {
			case <-db.checkpointStop:
				return
			default:
			}
			db.runBackgroundAdjacencyMaintenance()
			if db.memory && db.adjacencyMaintenanceComplete != nil {
				select {
				case db.adjacencyMaintenanceComplete <- struct{}{}:
				default:
				}
			}
			checkpointRequested := db.checkpointNeeded.Load()
			db.runBackgroundCheckpoint()
			if checkpointRequested && db.checkpointComplete != nil {
				select {
				case db.checkpointComplete <- struct{}{}:
				default:
				}
			}
		}
	}
}
