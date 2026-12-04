package engine

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/mrchypark/latticedb-go/internal/store"
)

const (
	changeStreamName           = "__lattice_changes"
	changefeedInlineValueBytes = 256 << 10
)

type StreamRecord = store.StreamRecord

type StreamReadOptions struct {
	Limit    uint
	MaxBytes uint64
}

type StreamReadResult struct {
	Records      []StreamRecord
	LastSequence uint64
	ByteLimited  bool
}

type streamSubscription struct {
	notify  chan struct{}
	waiters uint
}

func (db *DB) ReadStream(stream string, afterSequence uint64, limit uint, timeoutMS uint32) ([]StreamRecord, error) {
	result, err := db.readStream(nil, stream, afterSequence, StreamReadOptions{Limit: limit}, time.Duration(timeoutMS)*time.Millisecond)
	return result.Records, err
}

// ReadStreamContext reads stream records until a record is available, the byte
// budget is reached, or ctx is canceled. A zero MaxBytes disables the byte limit.
func (db *DB) ReadStreamContext(ctx context.Context, stream string, afterSequence uint64, opts StreamReadOptions) (StreamReadResult, error) {
	if ctx == nil {
		return StreamReadResult{}, fmt.Errorf("%w: stream read context is nil", ErrInvalidArgument)
	}
	return db.readStream(ctx, stream, afterSequence, opts, 0)
}

func (db *DB) readStream(ctx context.Context, stream string, afterSequence uint64, opts StreamReadOptions, timeout time.Duration) (StreamReadResult, error) {
	if err := validateStreamName(stream, true); err != nil {
		return StreamReadResult{}, err
	}
	if opts.Limit == 0 {
		return StreamReadResult{}, fmt.Errorf("%w: stream read limit must be positive", ErrInvalidArgument)
	}
	var deadline *time.Timer
	if ctx == nil && timeout > 0 {
		deadline = time.NewTimer(timeout)
	}
	defer func() {
		if deadline != nil {
			deadline.Stop()
		}
	}()
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return StreamReadResult{}, err
			}
		}
		if deadline != nil {
			select {
			case <-deadline.C:
				return StreamReadResult{Records: []StreamRecord{}}, nil
			default:
			}
		}
		db.mu.Lock()
		if db.closed {
			db.mu.Unlock()
			return StreamReadResult{}, ErrDatabaseClosed
		}
		if db.recoveryRequired {
			db.mu.Unlock()
			return StreamReadResult{}, ErrRecoveryRequired
		}
		// Keep the immutable stream generation with the lock boundary used to
		// subscribe below. Writers fork the store, so payload copying does not
		// need to hold the DB lock.
		generation := db.graph
		var lease *GenerationLease
		if generation.PageBase != nil {
			var err error
			lease, err = db.acquireGenerationLeaseLocked(generation, false)
			if err != nil {
				db.mu.Unlock()
				return StreamReadResult{}, err
			}
		}
		streams := generation.Streams
		nextSequence := streams.NextSequence(stream)
		db.mu.Unlock()
		read, readErr := streams.ReadBoundedContext(ctx, stream, afterSequence, opts.Limit, opts.MaxBytes)
		lease.Release()
		if readErr != nil {
			return StreamReadResult{}, readErr
		}
		result := StreamReadResult{Records: read.Records, LastSequence: read.LastSequence, ByteLimited: read.ByteLimited}
		if len(result.Records) != 0 || result.ByteLimited || ctx == nil && timeout == 0 {
			return result, nil
		}
		db.mu.Lock()
		if db.closed {
			db.mu.Unlock()
			return StreamReadResult{}, ErrDatabaseClosed
		}
		if db.recoveryRequired {
			db.mu.Unlock()
			return StreamReadResult{}, ErrRecoveryRequired
		}
		if db.graph.Streams.NextSequence(stream) != nextSequence {
			db.mu.Unlock()
			continue
		}
		subscription := db.subscribeStreamLocked(stream)
		db.mu.Unlock()
		if ctx != nil {
			select {
			case <-subscription.notify:
				db.unsubscribeStream(stream, subscription)
			case <-ctx.Done():
				db.unsubscribeStream(stream, subscription)
				return StreamReadResult{}, ctx.Err()
			}
			continue
		}
		select {
		case <-subscription.notify:
			db.unsubscribeStream(stream, subscription)
		case <-deadline.C:
			db.unsubscribeStream(stream, subscription)
			return result, nil
		}
	}
}

func (db *DB) GetStreamOffset(stream, consumer string) (uint64, bool, error) {
	if err := validateStreamName(stream, true); err != nil {
		return 0, false, err
	}
	if err := validateConsumer(consumer); err != nil {
		return 0, false, err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return 0, false, ErrDatabaseClosed
	}
	if db.recoveryRequired {
		return 0, false, ErrRecoveryRequired
	}
	offset, ok := db.graph.Streams.GetOffset(stream, consumer)
	return offset, ok, nil
}

func (db *DB) Changes(afterSequence uint64, limit uint, timeoutMS uint32) ([]StreamRecord, error) {
	return db.ReadStream(changeStreamName, afterSequence, limit, timeoutMS)
}

func (db *DB) ChangesContext(ctx context.Context, afterSequence uint64, opts StreamReadOptions) (StreamReadResult, error) {
	return db.ReadStreamContext(ctx, changeStreamName, afterSequence, opts)
}

func (tx *Tx) PublishStream(stream, kind string, payload any) error {
	_, err := tx.PublishStreamGetSequence(stream, kind, payload)
	return err
}

func (tx *Tx) PublishStreamGetSequence(stream, kind string, payload any) (uint64, error) {
	if err := tx.ensureWritable(); err != nil {
		return 0, err
	}
	if err := validateStreamName(stream, false); err != nil {
		return 0, err
	}
	if err := validateStreamKind(kind); err != nil {
		return 0, err
	}
	normalized, err := store.NormalizeValue(payload)
	if err != nil {
		return 0, err
	}
	if tx.graph.Streams.NextSequence(stream) == ^uint64(0) {
		return 0, fmt.Errorf("%w: stream sequence space exhausted", ErrResourceLimit)
	}
	sequence := tx.graph.Streams.Publish(stream, kind, normalized)
	tx.recordStreamOperation(store.StreamOperation{Type: "publish", Stream: stream, Sequence: sequence, Kind: kind, Payload: normalized})
	return sequence, nil
}

func (tx *Tx) SetStreamOffset(stream, consumer string, sequence uint64) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	if err := validateStreamName(stream, true); err != nil {
		return err
	}
	if err := validateConsumer(consumer); err != nil {
		return err
	}
	tx.graph.Streams.SetOffset(stream, consumer, sequence)
	tx.recordStreamOperation(store.StreamOperation{Type: "offset", Stream: stream, Consumer: consumer, Sequence: sequence})
	return nil
}

func (tx *Tx) TrimStream(stream string, beforeSequence uint64) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	if err := validateStreamName(stream, true); err != nil {
		return err
	}
	tx.graph.Streams.Trim(stream, beforeSequence)
	tx.recordStreamOperation(store.StreamOperation{Type: "trim", Stream: stream, Sequence: beforeSequence})
	return nil
}

func (db *DB) subscribeStreamLocked(stream string) *streamSubscription {
	if db.streamNotify == nil {
		db.streamNotify = map[string]*streamSubscription{}
	}
	subscription := db.streamNotify[stream]
	if subscription == nil {
		subscription = &streamSubscription{notify: make(chan struct{})}
		db.streamNotify[stream] = subscription
	}
	subscription.waiters++
	return subscription
}

func (db *DB) unsubscribeStream(stream string, subscription *streamSubscription) {
	db.mu.Lock()
	if subscription.waiters != 0 {
		subscription.waiters--
	}
	if subscription.waiters == 0 && db.streamNotify[stream] == subscription {
		delete(db.streamNotify, stream)
	}
	db.mu.Unlock()
}

func (db *DB) notifyStreamsLocked(operations []store.StreamOperation) {
	for _, operation := range operations {
		if operation.Type != "publish" && operation.Type != "trim" {
			continue
		}
		if subscription := db.streamNotify[operation.Stream]; subscription != nil {
			delete(db.streamNotify, operation.Stream)
			close(subscription.notify)
		}
	}
}

func (db *DB) notifyAllStreamsLocked() {
	for stream, subscription := range db.streamNotify {
		delete(db.streamNotify, stream)
		close(subscription.notify)
	}
}

func validateStreamName(name string, allowReserved bool) error {
	if err := store.ValidateStreamName(name, allowReserved); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	return nil
}

func validateStreamKind(kind string) error {
	if err := store.ValidateStreamKind(kind); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	return nil
}

func validateConsumer(consumer string) error { return validateStreamName(consumer, true) }

// countChangefeedEvents returns the number of events appendChangefeed would
// emit without touching stream state. Used for sequence-exhaustion preflight.
func (tx *Tx) countChangefeedEvents() uint64 {
	if tx.changes == nil {
		return 0
	}
	var count uint64
	for id := range tx.changes.deleteEdges {
		if tx.base != nil {
			if edge := tx.base.Edges.Get(id); edge != nil {
				count++
			}
		}
	}
	count += uint64(len(tx.changes.deleteNodes))
	for id := range tx.changes.upsertNodes {
		count += tx.countNodeChanges(tx.base.Nodes.Get(id), tx.graph.Nodes.Get(id))
	}
	for id := range tx.changes.upsertEdges {
		count += tx.countEdgeChanges(tx.base.Edges.Get(id), tx.graph.Edges.Get(id))
	}
	return count
}

func (tx *Tx) countNodeChanges(before, after *store.NodeRecord) uint64 {
	if after == nil {
		return 0
	}
	var count uint64
	if before == nil {
		count++
	}
	count += tx.countLabelChanges(before, after)
	count += tx.countPropertyChanges(beforeProperties(before), after.Properties, tx.trackedPropertyKeys("node", after.ID))
	return count
}

func (tx *Tx) countEdgeChanges(before, after *store.EdgeRecord) uint64 {
	if after == nil {
		return 0
	}
	var count uint64
	if before == nil {
		count++
	}
	count += tx.countPropertyChanges(beforePropertiesEdge(before), after.Properties, tx.trackedPropertyKeys("edge", after.ID))
	return count
}

func (tx *Tx) countLabelChanges(before, after *store.NodeRecord) uint64 {
	oldLabels := map[string]struct{}{}
	if before != nil {
		for _, label := range before.Labels {
			oldLabels[label] = struct{}{}
		}
	}
	newLabels := map[string]struct{}{}
	for _, label := range after.Labels {
		newLabels[label] = struct{}{}
	}
	var count uint64
	for label := range newLabels {
		if _, exists := oldLabels[label]; !exists {
			count++
		}
	}
	for label := range oldLabels {
		if _, exists := newLabels[label]; !exists {
			count++
		}
	}
	return count
}

func (tx *Tx) trackedPropertyKeys(entity string, id uint64) []string {
	if tx.changes == nil {
		return nil
	}
	if entity == "node" {
		return tx.changes.nodePropertyKeys[id]
	}
	return tx.changes.edgePropertyKeys[id]
}

func (tx *Tx) countPropertyChanges(before, after store.Properties, keys []string) uint64 {
	var count uint64
	if keys != nil {
		for _, key := range keys {
			oldValue, oldOK := before.Lookup(key)
			newValue, newOK := after.Lookup(key)
			if oldOK != newOK || oldOK && !reflect.DeepEqual(oldValue, newValue) {
				count++
			}
		}
		return count
	}
	for key := range before.All() {
		oldValue, oldOK := before.Lookup(key)
		newValue, newOK := after.Lookup(key)
		if oldOK && newOK && reflect.DeepEqual(oldValue, newValue) {
			continue
		}
		count++
	}
	for key := range after.All() {
		if _, oldOK := before.Lookup(key); oldOK {
			continue
		}
		count++
	}
	return count
}

func preflightChangefeedSequence(next, pending uint64) error {
	if pending != 0 && (next == ^uint64(0) || pending > ^uint64(0)-next) {
		return fmt.Errorf("%w: change stream sequence space exhausted", ErrResourceLimit)
	}
	return nil
}

func (tx *Tx) appendChangefeed() error {
	if tx.changes == nil || (!hasIDs(tx.changes.upsertNodes) && !hasIDs(tx.changes.deleteNodes) && !hasIDs(tx.changes.upsertEdges) && !hasIDs(tx.changes.deleteEdges)) {
		return nil
	}
	for id := range tx.changes.upsertNodes {
		if err := store.ValidateEntityID(id); err != nil {
			return err
		}
	}
	for id := range tx.changes.deleteNodes {
		if err := store.ValidateEntityID(id); err != nil {
			return err
		}
	}
	for id := range tx.changes.upsertEdges {
		if err := store.ValidateEntityID(id); err != nil {
			return err
		}
		if edge := tx.graph.Edges.Get(id); edge != nil {
			if err := store.ValidateEntityID(edge.SourceID); err != nil {
				return err
			}
			if err := store.ValidateEntityID(edge.TargetID); err != nil {
				return err
			}
		}
	}
	for id := range tx.changes.deleteEdges {
		if err := store.ValidateEntityID(id); err != nil {
			return err
		}
	}

	// Preflight: reject if changefeed events would exhaust the sequence space.
	pending := tx.countChangefeedEvents()
	if err := preflightChangefeedSequence(tx.graph.Streams.NextSequence(changeStreamName), pending); err != nil {
		return err
	}
	for _, id := range mapKeys(tx.changes.deleteEdges) {
		if edge := tx.base.Edges.Get(id); edge != nil {
			if err := store.ValidateEntityID(edge.SourceID); err != nil {
				return err
			}
			if err := store.ValidateEntityID(edge.TargetID); err != nil {
				return err
			}
			tx.appendChange("edge.delete", map[string]any{"edge_id": int64(id), "source_id": int64(edge.SourceID), "target_id": int64(edge.TargetID), "type": edge.Type})
		}
	}
	for _, id := range mapKeys(tx.changes.deleteNodes) {
		tx.appendChange("node.delete", map[string]any{"node_id": int64(id)})
	}
	for _, id := range mapKeys(tx.changes.upsertNodes) {
		tx.appendNodeChanges(tx.base.Nodes.Get(id), tx.graph.Nodes.Get(id))
	}
	for _, id := range mapKeys(tx.changes.upsertEdges) {
		tx.appendEdgeChanges(tx.base.Edges.Get(id), tx.graph.Edges.Get(id))
	}
	through, trimmed, err := tx.graph.Streams.TrimToBytesContext(context.Background(), changeStreamName, tx.db.changefeedMaxBytes)
	if err != nil {
		return err
	}
	if trimmed {
		tx.recordStreamOperation(store.StreamOperation{Type: "trim", Stream: changeStreamName, Sequence: through})
	}
	return nil
}

func (tx *Tx) appendNodeChanges(before, after *store.NodeRecord) {
	if after == nil {
		return
	}
	if before == nil {
		tx.appendChange("node.insert", map[string]any{"node_id": int64(after.ID)})
	}
	tx.appendLabelChanges(after.ID, before, after)
	tx.appendPropertyChanges("node", after.ID, beforeProperties(before), after.Properties)
}

func (tx *Tx) appendEdgeChanges(before, after *store.EdgeRecord) {
	if after == nil {
		return
	}
	if before == nil {
		tx.appendChange("edge.insert", map[string]any{"edge_id": int64(after.ID), "source_id": int64(after.SourceID), "target_id": int64(after.TargetID), "type": after.Type})
	}
	tx.appendPropertyChanges("edge", after.ID, beforePropertiesEdge(before), after.Properties)
}

func (tx *Tx) appendLabelChanges(nodeID uint64, before, after *store.NodeRecord) {
	oldLabels := map[string]struct{}{}
	if before != nil {
		for _, label := range before.Labels {
			oldLabels[label] = struct{}{}
		}
	}
	newLabels := map[string]struct{}{}
	for _, label := range after.Labels {
		newLabels[label] = struct{}{}
	}
	for _, label := range sortedStringSet(newLabels) {
		if _, exists := oldLabels[label]; !exists {
			tx.appendChange("node.label_add", map[string]any{"node_id": int64(nodeID), "label": label})
		}
	}
	for _, label := range sortedStringSet(oldLabels) {
		if _, exists := newLabels[label]; !exists {
			tx.appendChange("node.label_remove", map[string]any{"node_id": int64(nodeID), "label": label})
		}
	}
}

func (tx *Tx) appendPropertyChanges(entity string, id uint64, before, after store.Properties) {
	keys := tx.trackedPropertyKeys(entity, id)
	if keys == nil {
		keys = make([]string, 0, before.Len()+after.Len())
		for key := range before.All() {
			keys = append(keys, key)
		}
		for key := range after.All() {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
	} else {
		slices.Sort(keys)
	}
	for _, key := range keys {
		oldValue, oldOK := before.Lookup(key)
		newValue, newOK := after.Lookup(key)
		if oldOK == newOK && (!oldOK || reflect.DeepEqual(oldValue, newValue)) {
			continue
		}
		payload := make(map[string]any, 6)
		payload["key"] = key
		if entity == "node" {
			payload["node_id"] = int64(id)
		} else {
			payload["edge_id"] = int64(id)
		}
		if newOK {
			nv, nomit := tx.changefeedValue(newValue)
			payload["new_value"] = nv
			payload["new_value_omitted"] = nomit
			if oldOK {
				ov, oomit := tx.changefeedValue(oldValue)
				payload["old_value"] = ov
				payload["old_value_omitted"] = oomit
			}
			tx.appendChange(entity+".property_set", payload)
			continue
		}
		ov, oomit := tx.changefeedValue(oldValue)
		payload["old_value"] = ov
		payload["old_value_omitted"] = oomit
		tx.appendChange(entity+".property_remove", payload)
	}
}

func (tx *Tx) changefeedValue(value any) (any, bool) {
	encodedBytes := store.EstimatePropertyIndexValueBytes(value)
	inlineLimit := min(uint64(changefeedInlineValueBytes), tx.db.changefeedMaxBytes/4)
	if encodedBytes <= inlineLimit {
		return store.CloneValue(value), false
	}
	return map[string]any{
		"__lattice_value_omitted": true,
		"type":                    changefeedValueType(value),
		"encoded_bytes":           int64(min(encodedBytes, uint64(^uint64(0)>>1))),
	}, true
}

func changefeedValueType(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case bool:
		return "bool"
	case int64:
		return "int"
	case float64:
		return "float"
	case string:
		return "string"
	case []byte:
		return "bytes"
	case []float32:
		return "vector"
	case []any:
		return "list"
	case map[string]any:
		return "map"
	default:
		return "unknown"
	}
}

func (tx *Tx) appendChange(kind string, payload map[string]any) {
	sequence := tx.graph.Streams.PublishOwned(changeStreamName, kind, payload)
	tx.recordStreamOperation(store.StreamOperation{Type: "publish", Stream: changeStreamName, Sequence: sequence, Kind: kind, Payload: payload})
}

func (tx *Tx) recordStreamOperation(operation store.StreamOperation) {
	tx.changes.streamsChanged = true
	tx.changes.streamOperations = append(tx.changes.streamOperations, operation)
}

func hasIDs(values map[uint64]struct{}) bool { return len(values) != 0 }

func beforeProperties(node *store.NodeRecord) store.Properties {
	if node == nil {
		return store.Properties{}
	}
	return node.Properties
}

func beforePropertiesEdge(edge *store.EdgeRecord) store.Properties {
	if edge == nil {
		return store.Properties{}
	}
	return edge.Properties
}

func sortedStringSet(values map[string]struct{}) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
