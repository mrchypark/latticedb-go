package store

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

// StreamRecord is one durable, per-stream event.
type StreamRecord struct {
	Sequence uint64
	Kind     string
	Payload  any
}

// StreamReadResult is one bounded stream read.
type StreamReadResult struct {
	Records      []StreamRecord
	LastSequence uint64
	ByteLimited  bool
	bytes        uint64
}

// StreamOperation describes one ordered, transactional stream mutation for a
// WAL delta. It is internal to the repository packages despite being exported
// for the engine package.
type StreamOperation struct {
	Type     string
	Stream   string
	Consumer string
	Sequence uint64
	Kind     string
	Payload  any
}

const streamChunkSize = uint64(64)

type streamLog struct {
	tail          *streamChunk
	first         uint64
	count         uint64
	diskCount     uint64
	bytes         uint64
	snapshotBytes uint64
}

// Byte totals include preceding chunks, including any logically trimmed prefix.
type streamChunk struct {
	previous      *streamChunk
	skips         []*streamChunk
	records       []StreamRecord
	bytes         uint64
	snapshotBytes uint64
}

// StreamStore keeps system streams separate from graph data. Fork shares its
// immutable state; the first stream write copies the outer streams and next
// maps. Offset writes copy the outer offsets map and selected consumer map.
type StreamStore struct {
	streams       map[string]streamLog
	next          map[string]uint64
	offsets       map[string]map[string]uint64
	streamsCloned bool
	nextCloned    bool
	offsetsCloned bool
	clonedStreams map[string]struct{}
	clonedOffsets map[string]struct{}
	logicalBytes  uint64
	snapshotBytes uint64
	page          *pageStreamSource
	pageErr       error
}

type persistedStreams struct {
	Streams []persistedStream       `json:"streams,omitempty"`
	Offsets []persistedStreamOffset `json:"offsets,omitempty"`
}

type persistedStream struct {
	Name    string                  `json:"name"`
	Next    uint64                  `json:"next"`
	Records []persistedStreamRecord `json:"records,omitempty"`
}

type persistedStreamRecord struct {
	Sequence uint64         `json:"sequence"`
	Kind     string         `json:"kind"`
	Payload  persistedValue `json:"payload"`
}

type persistedStreamOffset struct {
	Stream   string `json:"stream"`
	Consumer string `json:"consumer"`
	Sequence uint64 `json:"sequence"`
}

type persistedStreamOperation struct {
	Type     string         `json:"type"`
	Stream   string         `json:"stream"`
	Consumer string         `json:"consumer,omitempty"`
	Sequence uint64         `json:"sequence"`
	Kind     string         `json:"kind,omitempty"`
	Payload  persistedValue `json:"payload,omitempty"`
}

func NewStreamStore() StreamStore {
	return StreamStore{
		streams: map[string]streamLog{},
		next:    map[string]uint64{},
		offsets: map[string]map[string]uint64{},
	}
}

func ValidateStreamName(value string, allowReserved bool) error {
	if value == "" || len(value) > 255 || !utf8.ValidString(value) {
		return errorsNewStreamName()
	}
	if !allowReserved && strings.HasPrefix(value, "__lattice_") {
		return errorsNewStreamName()
	}
	return nil
}

func ValidateStreamKind(value string) error {
	if value == "" || len(value) > 255 || !utf8.ValidString(value) {
		return errorsNewStreamName()
	}
	return nil
}

func errorsNewStreamName() error { return fmt.Errorf("invalid stream name, kind, or consumer") }

func (store StreamStore) Fork() StreamStore {
	return StreamStore{
		streams:       store.streams,
		next:          store.next,
		offsets:       store.offsets,
		logicalBytes:  store.logicalBytes,
		snapshotBytes: store.snapshotBytes,
		page:          store.page,
		pageErr:       store.pageErr,
	}
}

func (store StreamStore) Read(name string, after uint64, limit uint) []StreamRecord {
	return store.ReadBounded(name, after, limit, 0).Records
}

// ReadContext reads records while propagating page and context errors.
func (store StreamStore) ReadContext(ctx context.Context, name string, after uint64, limit uint) ([]StreamRecord, error) {
	result, err := store.ReadBoundedContext(ctx, name, after, limit, 0)
	return result.Records, err
}

// ReadBounded returns at most limit records without cloning a record that
// would exceed maxBytes. A zero maxBytes disables the byte limit.
func (store StreamStore) ReadBounded(name string, after uint64, limit uint, maxBytes uint64) StreamReadResult {
	result, _ := store.readBoundedTraverse(context.Background(), name, after, limit, maxBytes)
	return result
}

// ReadBoundedContext is like ReadBounded but propagates ctx cancellation
// during traversal and cloning. Callers must discard partial records on error.
func (store StreamStore) ReadBoundedContext(ctx context.Context, name string, after uint64, limit uint, maxBytes uint64) (StreamReadResult, error) {
	return store.readBoundedTraverse(ctx, name, after, limit, maxBytes)
}

func (store StreamStore) readBoundedTraverse(ctx context.Context, name string, after uint64, limit uint, maxBytes uint64) (StreamReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StreamReadResult{}, err
	}
	if store.pageErr != nil {
		return StreamReadResult{}, store.pageErr
	}
	log := store.streams[name]
	if limit == 0 || log.count == 0 {
		return StreamReadResult{Records: []StreamRecord{}}, nil
	}
	if after >= log.first+log.count-1 {
		return StreamReadResult{Records: []StreamRecord{}}, nil
	}
	if store.page != nil {
		return store.readPageBounded(ctx, name, after, limit, maxBytes)
	}
	sequence := after + 1
	if sequence < log.first {
		sequence = log.first
	}
	available := log.count
	if sequence > log.first {
		available -= min(available, sequence-log.first)
	}
	take := min(uint64(limit), available)
	if maxBytes != 0 && maxBytes/48 < take {
		take = maxBytes/48 + 1
	}
	end := sequence + take - 1
	endChunk := log.chunk(end)
	if endChunk == nil {
		return StreamReadResult{Records: []StreamRecord{}}, nil
	}
	result := StreamReadResult{Records: make([]StreamRecord, 0, take)}
	if sequence >= endChunk.records[0].Sequence {
		start := int(sequence - endChunk.records[0].Sequence)
		for _, record := range endChunk.records[start : start+int(take)] {
			if err := result.appendCtx(ctx, record, maxBytes); err != nil {
				return result, err
			}
			if result.ByteLimited {
				return result, ctx.Err()
			}
		}
		return result, ctx.Err()
	}
	chunks := make([]*streamChunk, 0, (take+streamChunkSize-1)/streamChunkSize+1)
	for chunk := endChunk; chunk != nil && chunk.records[len(chunk.records)-1].Sequence >= sequence; chunk = chunk.previous {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		chunks = append(chunks, chunk)
	}
	slices.Reverse(chunks)
	for _, chunk := range chunks {
		for _, record := range chunk.records {
			if record.Sequence >= sequence && record.Sequence <= end {
				if err := result.appendCtx(ctx, record, maxBytes); err != nil {
					return result, err
				}
				if result.ByteLimited {
					return result, ctx.Err()
				}
			}
		}
	}
	return result, ctx.Err()
}

func (result *StreamReadResult) appendCtx(ctx context.Context, record StreamRecord, maxBytes uint64) error {
	valueBytes, err := estimateValueBytesContext(ctx, record.Payload)
	if err != nil {
		return err
	}
	bytes := snapshotAdd(uint64(len(record.Kind))+48, valueBytes)
	if maxBytes != 0 && (bytes > maxBytes || result.bytes > maxBytes-bytes) {
		result.ByteLimited = true
		return nil
	}
	if budget := pageReadBudgetFromContext(ctx); budget != nil {
		if err := budget.ReservePageRead(0, bytes); err != nil {
			return err
		}
	}
	cloned, err := CloneValueContext(ctx, record.Payload)
	if err != nil {
		return err
	}
	result.Records = append(result.Records, StreamRecord{Sequence: record.Sequence, Kind: record.Kind, Payload: cloned})
	result.LastSequence = record.Sequence
	result.bytes = snapshotAdd(result.bytes, bytes)
	return nil
}

func (store StreamStore) StreamBytes(name string) uint64 { return store.streams[name].bytes }

func (store *StreamStore) TrimToBytes(name string, maxBytes uint64) (uint64, bool) {
	if store.page != nil {
		through, trimmed, err := store.TrimToBytesContext(context.Background(), name, maxBytes)
		if err != nil {
			store.pageErr = err
		}
		return through, trimmed
	}
	log := store.streams[name]
	if log.bytes <= maxBytes || log.count == 0 {
		return 0, false
	}
	target := maxBytes / 2
	var retained uint64
	through := log.first - 1
	for chunk := log.tail; chunk != nil && chunk.records[len(chunk.records)-1].Sequence >= log.first; chunk = chunk.previous {
		for index := len(chunk.records) - 1; index >= 0; index-- {
			if chunk.records[index].Sequence < log.first {
				continue
			}
			recordBytes := streamRecordBytes(chunk.records[index])
			if snapshotAdd(retained, recordBytes) > target {
				store.Trim(name, chunk.records[index].Sequence)
				return chunk.records[index].Sequence, true
			}
			retained = snapshotAdd(retained, recordBytes)
			through = chunk.records[index].Sequence - 1
		}
	}
	if through >= log.first {
		store.Trim(name, through)
		return through, true
	}
	return 0, false
}

// TrimToBytesContext is TrimToBytes with errors propagated from page-backed
// records. Callers that use a disk-backed store should prefer this method.
func (store *StreamStore) TrimToBytesContext(ctx context.Context, name string, maxBytes uint64) (uint64, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if store.page == nil {
		through, trimmed := store.TrimToBytes(name, maxBytes)
		return through, trimmed, nil
	}
	log := store.streams[name]
	if log.bytes <= maxBytes || log.count == 0 {
		return 0, false, nil
	}
	store.cloneStream(name)
	target := maxBytes / 2
	var retained uint64
	through := log.first - 1
	for sequence := log.first + log.count; sequence > log.first; {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		sequence--
		record, err := store.pageRecord(ctx, name, sequence)
		if err != nil {
			return 0, false, err
		}
		recordBytes := streamRecordBytes(record)
		if snapshotAdd(retained, recordBytes) > target {
			through = sequence
			break
		}
		retained = snapshotAdd(retained, recordBytes)
	}
	if through >= log.first {
		if err := store.trimPage(ctx, name, through); err != nil {
			return 0, false, err
		}
		return through, true, nil
	}
	return 0, false, nil
}

func (store StreamStore) NextSequence(name string) uint64 {
	if next := store.next[name]; next != 0 {
		return next
	}
	return 1
}

func (store StreamStore) GetOffset(name, consumer string) (uint64, bool) {
	offset, ok := store.offsets[name][consumer]
	return offset, ok
}

func (store *StreamStore) Publish(name, kind string, payload any) uint64 {
	return store.publish(name, kind, CloneValue(payload))
}

// PublishOwned publishes a payload that the caller will not mutate after the
// call. It avoids cloning freshly-created changefeed maps and nested values.
func (store *StreamStore) PublishOwned(name, kind string, payload any) uint64 {
	return store.publish(name, kind, payload)
}

func (store *StreamStore) publish(name, kind string, payload any) uint64 {
	newStream := store.next[name] == 0
	store.cloneStream(name)
	sequence := store.next[name]
	if sequence == 0 {
		sequence = 1
	}
	store.next[name] = sequence + 1
	log := store.streams[name]
	record := StreamRecord{Sequence: sequence, Kind: kind, Payload: payload}
	recordBytes := streamRecordBytes(record)
	recordSnapshotBytes := streamRecordSnapshotBytes(record)
	if log.tail == nil || len(log.tail.records) == int(streamChunkSize) {
		log.tail = newStreamChunk(log.tail, []StreamRecord{record})
	} else {
		records := make([]StreamRecord, len(log.tail.records)+1)
		copy(records, log.tail.records)
		records[len(log.tail.records)] = record
		log.tail = &streamChunk{
			previous:      log.tail.previous,
			skips:         log.tail.skips,
			records:       records,
			bytes:         snapshotAdd(log.tail.bytes, recordBytes),
			snapshotBytes: snapshotAdd(log.tail.snapshotBytes, recordSnapshotBytes),
		}
	}
	if log.count == 0 {
		log.first = sequence
	}
	log.count++
	log.bytes = snapshotAdd(log.bytes, recordBytes)
	log.snapshotBytes = snapshotAdd(log.snapshotBytes, recordSnapshotBytes)
	store.logicalBytes = snapshotAdd(store.logicalBytes, recordBytes)
	store.snapshotBytes = snapshotAdd(store.snapshotBytes, recordSnapshotBytes)
	if newStream {
		store.logicalBytes = snapshotAdd(store.logicalBytes, uint64(len(name))+64)
		store.snapshotBytes = snapshotAdd(store.snapshotBytes, streamSnapshotBytes(name))
	}
	store.streams[name] = log
	return sequence
}

func (store *StreamStore) SetOffset(name, consumer string, sequence uint64) {
	if store.next[name] == 0 {
		store.cloneStream(name)
		store.next[name] = 1
		store.logicalBytes = snapshotAdd(store.logicalBytes, uint64(len(name))+64)
		store.snapshotBytes = snapshotAdd(store.snapshotBytes, streamSnapshotBytes(name))
	}
	_, existed := store.offsets[name][consumer]
	store.cloneOffset(name)
	store.offsets[name][consumer] = sequence
	if !existed {
		store.logicalBytes = snapshotAdd(store.logicalBytes, uint64(len(name)+len(consumer))+48)
		store.snapshotBytes = snapshotAdd(store.snapshotBytes, streamOffsetSnapshotBytes(name, consumer))
	}
}

func (store *StreamStore) Trim(name string, through uint64) {
	store.cloneStream(name)
	if store.next[name] == 0 {
		store.next[name] = 1
		store.logicalBytes = snapshotAdd(store.logicalBytes, uint64(len(name))+64)
		store.snapshotBytes = snapshotAdd(store.snapshotBytes, streamSnapshotBytes(name))
	}
	log := store.streams[name]
	if store.page != nil {
		if err := store.trimPage(context.Background(), name, through); err != nil {
			store.pageErr = err
		}
		return
	}
	if log.count == 0 || through < log.first {
		return
	}
	last := log.first + log.count - 1
	trimmedThrough := min(through, last)
	startChunk := log.chunk(log.first)
	endChunk := log.chunk(trimmedThrough)
	startBytes, startSnapshotBytes := streamChunkBytesThrough(startChunk, log.first-1)
	endBytes, endSnapshotBytes := streamChunkBytesThrough(endChunk, trimmedThrough)
	removedBytes := endBytes - startBytes
	removedSnapshotBytes := endSnapshotBytes - startSnapshotBytes
	saturated := log.tail.bytes == ^uint64(0) || log.tail.snapshotBytes == ^uint64(0) || startBytes == ^uint64(0) || endBytes == ^uint64(0) || startSnapshotBytes == ^uint64(0) || endSnapshotBytes == ^uint64(0) || log.bytes == ^uint64(0) || log.snapshotBytes == ^uint64(0) || removedBytes > log.bytes || removedSnapshotBytes > log.snapshotBytes || store.logicalBytes == ^uint64(0) || store.snapshotBytes == ^uint64(0) || removedBytes > store.logicalBytes || removedSnapshotBytes > store.snapshotBytes
	removed := trimmedThrough - log.first + 1
	log.count -= removed
	log.first = trimmedThrough + 1
	if log.count == 0 {
		log.first = 0
		log.tail = nil
		log.bytes = 0
		log.snapshotBytes = 0
	} else if !saturated {
		log.bytes -= removedBytes
		log.snapshotBytes -= removedSnapshotBytes
	}
	if !saturated {
		store.logicalBytes -= removedBytes
		store.snapshotBytes -= removedSnapshotBytes
	}
	// Compact once hidden bytes reach visible bytes, amortizing repeated head trims.
	if log.count != 0 && (saturated || log.tail.bytes-log.bytes >= log.bytes) {
		chunks := make([]*streamChunk, 0, (log.count+streamChunkSize-1)/streamChunkSize)
		for chunk := log.tail; chunk != nil && chunk.records[len(chunk.records)-1].Sequence >= log.first; chunk = chunk.previous {
			chunks = append(chunks, chunk)
		}
		var tail *streamChunk
		for index := len(chunks) - 1; index >= 0; index-- {
			records := chunks[index].records
			start := 0
			for start < len(records) && records[start].Sequence < log.first {
				start++
			}
			if start < len(records) {
				tail = newStreamChunk(tail, slices.Clone(records[start:]))
			}
		}
		log.tail = tail
		log.bytes = tail.bytes
		log.snapshotBytes = tail.snapshotBytes
	}
	store.streams[name] = log
	if saturated {
		store.logicalBytes = calculateStreamStoreBytes(*store)
		store.snapshotBytes = calculateStreamStoreSnapshotBytes(*store)
	}
}

func newStreamChunk(previous *streamChunk, records []StreamRecord) *streamChunk {
	chunk := &streamChunk{previous: previous, records: records}
	if previous != nil {
		chunk.bytes = previous.bytes
		chunk.snapshotBytes = previous.snapshotBytes
	}
	for _, record := range records {
		chunk.bytes = snapshotAdd(chunk.bytes, streamRecordBytes(record))
		chunk.snapshotBytes = snapshotAdd(chunk.snapshotBytes, streamRecordSnapshotBytes(record))
	}
	if previous == nil {
		return chunk
	}
	chunk.skips = append(chunk.skips, previous)
	for level := 1; ; level++ {
		ancestor := chunk.skips[level-1]
		if len(ancestor.skips) < level {
			break
		}
		chunk.skips = append(chunk.skips, ancestor.skips[level-1])
	}
	return chunk
}

func streamChunkBytesThrough(chunk *streamChunk, sequence uint64) (uint64, uint64) {
	if chunk == nil {
		return 0, 0
	}
	bytes := uint64(0)
	snapshotBytes := uint64(0)
	if chunk.previous != nil {
		bytes = chunk.previous.bytes
		snapshotBytes = chunk.previous.snapshotBytes
	}
	for _, record := range chunk.records {
		if record.Sequence > sequence {
			break
		}
		bytes = snapshotAdd(bytes, streamRecordBytes(record))
		snapshotBytes = snapshotAdd(snapshotBytes, streamRecordSnapshotBytes(record))
	}
	return bytes, snapshotBytes
}

func (log streamLog) chunk(sequence uint64) *streamChunk {
	chunk := log.tail
	if chunk == nil || log.count == 0 || sequence < log.first || sequence > chunk.records[len(chunk.records)-1].Sequence {
		return nil
	}
	for level := len(chunk.skips) - 1; level >= 0; level-- {
		if level >= len(chunk.skips) {
			continue
		}
		candidate := chunk.skips[level]
		if candidate.records[len(candidate.records)-1].Sequence >= sequence {
			chunk = candidate
		}
	}
	if sequence < chunk.records[0].Sequence {
		return nil
	}
	return chunk
}

func BuildPersistedStreamOperations(operations []StreamOperation) ([]persistedStreamOperation, error) {
	encoded := make([]persistedStreamOperation, 0, len(operations))
	for _, operation := range operations {
		if err := ValidateStreamName(operation.Stream, true); err != nil {
			return nil, err
		}
		persisted := persistedStreamOperation{Type: operation.Type, Stream: operation.Stream, Consumer: operation.Consumer, Sequence: operation.Sequence, Kind: operation.Kind}
		switch operation.Type {
		case "publish":
			if operation.Sequence == 0 {
				return nil, fmt.Errorf("invalid stream sequence")
			}
			if err := ValidateStreamKind(operation.Kind); err != nil {
				return nil, err
			}
			payload, err := encodeValue(operation.Payload)
			if err != nil {
				return nil, err
			}
			persisted.Payload = payload
		case "offset":
			if err := ValidateStreamName(operation.Consumer, true); err != nil {
				return nil, err
			}
		case "trim":
		default:
			return nil, fmt.Errorf("invalid stream operation")
		}
		encoded = append(encoded, persisted)
	}
	return encoded, nil
}

func ApplyPersistedStreamOperations(store StreamStore, operations []persistedStreamOperation) (StreamStore, error) {
	updated := store.Fork()
	for _, operation := range operations {
		if err := ValidateStreamName(operation.Stream, true); err != nil {
			return StreamStore{}, err
		}
		switch operation.Type {
		case "publish":
			if operation.Sequence == 0 || operation.Sequence != updated.NextSequence(operation.Stream) {
				return StreamStore{}, fmt.Errorf("invalid stream sequence")
			}
			if err := ValidateStreamKind(operation.Kind); err != nil {
				return StreamStore{}, err
			}
			payload, err := decodeStreamValue(operation.Stream, operation.Payload)
			if err != nil {
				return StreamStore{}, err
			}
			updated.Publish(operation.Stream, operation.Kind, payload)
		case "offset":
			if err := ValidateStreamName(operation.Consumer, true); err != nil {
				return StreamStore{}, err
			}
			updated.SetOffset(operation.Stream, operation.Consumer, operation.Sequence)
		case "trim":
			updated.Trim(operation.Stream, operation.Sequence)
		default:
			return StreamStore{}, fmt.Errorf("invalid stream operation")
		}
		if updated.pageErr != nil {
			return StreamStore{}, updated.pageErr
		}
	}
	return updated, nil
}

func (store *StreamStore) cloneStream(name string) {
	if !store.streamsCloned {
		store.streams = maps.Clone(store.streams)
		store.streamsCloned = true
	}
	if !store.nextCloned {
		store.next = maps.Clone(store.next)
		store.nextCloned = true
	}
	if store.clonedStreams == nil {
		store.clonedStreams = map[string]struct{}{}
	}
	if _, ok := store.clonedStreams[name]; !ok {
		store.clonedStreams[name] = struct{}{}
	}
}

func (store *StreamStore) cloneOffset(name string) {
	if !store.offsetsCloned {
		store.offsets = maps.Clone(store.offsets)
		store.offsetsCloned = true
	}
	if store.clonedOffsets == nil {
		store.clonedOffsets = map[string]struct{}{}
	}
	if _, ok := store.clonedOffsets[name]; !ok {
		store.offsets[name] = maps.Clone(store.offsets[name])
		if store.offsets[name] == nil {
			store.offsets[name] = map[string]uint64{}
		}
		store.clonedOffsets[name] = struct{}{}
	}
}

func buildPersistedStreams(store StreamStore) (persistedStreams, error) {
	state := persistedStreams{Streams: make([]persistedStream, 0, len(store.next))}
	names := make([]string, 0, len(store.next))
	for name := range store.next {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if err := ValidateStreamName(name, true); err != nil {
			return persistedStreams{}, err
		}
		log := store.streams[name]
		stream := persistedStream{Name: name, Next: store.next[name], Records: make([]persistedStreamRecord, 0, log.count)}
		var previous uint64
		err := store.visitStreamRecords(context.Background(), name, func(record StreamRecord) error {
			if record.Sequence == 0 || record.Sequence <= previous || record.Sequence >= stream.Next || previous != 0 && record.Sequence != previous+1 {
				return fmt.Errorf("invalid stream sequence")
			}
			if err := ValidateStreamKind(record.Kind); err != nil {
				return err
			}
			payload, err := encodeValue(record.Payload)
			if err != nil {
				return err
			}
			stream.Records = append(stream.Records, persistedStreamRecord{Sequence: record.Sequence, Kind: record.Kind, Payload: payload})
			previous = record.Sequence
			return nil
		})
		if err != nil {
			return persistedStreams{}, err
		}
		if previous != 0 && stream.Next != previous+1 {
			return persistedStreams{}, fmt.Errorf("invalid stream next sequence")
		}
		if stream.Next == 0 {
			stream.Next = 1
		}
		state.Streams = append(state.Streams, stream)
	}
	for _, stream := range names {
		consumers := make([]string, 0, len(store.offsets[stream]))
		for consumer := range store.offsets[stream] {
			consumers = append(consumers, consumer)
		}
		slices.Sort(consumers)
		for _, consumer := range consumers {
			if err := ValidateStreamName(consumer, true); err != nil {
				return persistedStreams{}, err
			}
			state.Offsets = append(state.Offsets, persistedStreamOffset{Stream: stream, Consumer: consumer, Sequence: store.offsets[stream][consumer]})
		}
	}
	return state, nil
}

func decodePersistedStreams(state persistedStreams) (StreamStore, error) {
	store := NewStreamStore()
	for _, stream := range state.Streams {
		if err := ValidateStreamName(stream.Name, true); err != nil {
			return StreamStore{}, err
		}
		if _, exists := store.streams[stream.Name]; exists || stream.Next == 0 {
			return StreamStore{}, fmt.Errorf("invalid persisted stream")
		}
		var previous uint64
		records := make([]StreamRecord, 0, len(stream.Records))
		for _, record := range stream.Records {
			if record.Sequence == 0 || record.Sequence <= previous || record.Sequence >= stream.Next || previous != 0 && record.Sequence != previous+1 {
				return StreamStore{}, fmt.Errorf("invalid persisted stream sequence")
			}
			if err := ValidateStreamKind(record.Kind); err != nil {
				return StreamStore{}, err
			}
			payload, err := decodeStreamValue(stream.Name, record.Payload)
			if err != nil {
				return StreamStore{}, err
			}
			records = append(records, StreamRecord{Sequence: record.Sequence, Kind: record.Kind, Payload: payload})
			previous = record.Sequence
		}
		if previous != 0 && stream.Next != previous+1 {
			return StreamStore{}, fmt.Errorf("invalid persisted stream next sequence")
		}
		var log streamLog
		for start := 0; start < len(records); start += int(streamChunkSize) {
			end := min(start+int(streamChunkSize), len(records))
			log.tail = newStreamChunk(log.tail, slices.Clone(records[start:end]))
		}
		if len(records) != 0 {
			log.first = records[0].Sequence
			log.count = uint64(len(records))
		}
		for _, record := range records {
			log.bytes = snapshotAdd(log.bytes, streamRecordBytes(record))
			log.snapshotBytes = snapshotAdd(log.snapshotBytes, streamRecordSnapshotBytes(record))
		}
		store.streams[stream.Name] = log
		store.next[stream.Name] = stream.Next
	}
	for _, offset := range state.Offsets {
		if err := ValidateStreamName(offset.Stream, true); err != nil {
			return StreamStore{}, err
		}
		if err := ValidateStreamName(offset.Consumer, true); err != nil {
			return StreamStore{}, err
		}
		if _, exists := store.streams[offset.Stream]; !exists {
			store.streams[offset.Stream] = streamLog{}
			store.next[offset.Stream] = 1
		}
		if store.offsets[offset.Stream] == nil {
			store.offsets[offset.Stream] = map[string]uint64{}
		}
		if _, exists := store.offsets[offset.Stream][offset.Consumer]; exists {
			return StreamStore{}, fmt.Errorf("duplicate persisted stream offset")
		}
		store.offsets[offset.Stream][offset.Consumer] = offset.Sequence
	}
	store.logicalBytes = calculateStreamStoreBytes(store)
	store.snapshotBytes = calculateStreamStoreSnapshotBytes(store)
	return store, nil
}

func streamStoreBytes(store StreamStore) uint64 {
	return store.logicalBytes
}

// streamStoreSnapshotBytes bounds the JSON representation used by snapshots.
// It is deliberately separate from logicalBytes, which defines the public
// stream read and retention byte budget.
func streamStoreSnapshotBytes(store StreamStore) uint64 {
	return store.snapshotBytes
}

func calculateStreamStoreSnapshotBytes(store StreamStore) uint64 {
	if store.page != nil {
		return store.snapshotBytes
	}
	var size uint64
	for name := range store.next {
		log := store.streams[name]
		size = snapshotAdd(size, streamSnapshotBytes(name))
		for chunk := log.tail; chunk != nil && chunk.records[len(chunk.records)-1].Sequence >= log.first; chunk = chunk.previous {
			for _, record := range chunk.records {
				if record.Sequence < log.first {
					continue
				}
				size = snapshotAdd(size, streamRecordSnapshotBytes(record))
			}
		}
	}
	for stream, consumers := range store.offsets {
		for consumer := range consumers {
			size = snapshotAdd(size, streamOffsetSnapshotBytes(stream, consumer))
		}
	}
	return size
}

func streamSnapshotBytes(name string) uint64 {
	return snapshotAdd(snapshotMul(uint64(len(name)), 6), 64)
}

func streamOffsetSnapshotBytes(stream, consumer string) uint64 {
	return snapshotAdd(snapshotAdd(snapshotMul(uint64(len(stream)), 6), snapshotMul(uint64(len(consumer)), 6)), 48)
}

func streamRecordSnapshotBytes(record StreamRecord) uint64 {
	return snapshotAdd(snapshotMul(uint64(len(record.Kind)), 6), snapshotAdd(48, estimateValueBytes(record.Payload)))
}

func calculateStreamStoreBytes(store StreamStore) uint64 {
	if store.page != nil {
		return store.logicalBytes
	}
	var size uint64
	for name := range store.next {
		log := store.streams[name]
		size = snapshotAdd(size, uint64(len(name))+64)
		for chunk := log.tail; chunk != nil && chunk.records[len(chunk.records)-1].Sequence >= log.first; chunk = chunk.previous {
			for _, record := range chunk.records {
				if record.Sequence < log.first {
					continue
				}
				size = snapshotAdd(size, snapshotAdd(uint64(len(record.Kind))+48, estimateValueBytes(record.Payload)))
			}
		}
	}
	for stream, consumers := range store.offsets {
		for consumer := range consumers {
			size = snapshotAdd(size, uint64(len(stream)+len(consumer))+48)
		}
	}
	return size
}

func streamRecordBytes(record StreamRecord) uint64 {
	return snapshotAdd(uint64(len(record.Kind))+48, estimateValueBytes(record.Payload))
}
