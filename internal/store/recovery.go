package store

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/search"
)

var ErrCommitOutcomeUnknown = errors.New("commit outcome is unknown")
var ErrLoadResourceLimit = errors.New("database load resource limit exceeded")
var errUnsupportedStorageFormat = errors.New("unsupported database storage format")
var ErrDerivedIndexResourceLimit = errors.New("derived index resource limit exceeded")

// RecoveryLimits bounds the total work needed to load a checkpoint and WAL.
// A zero value leaves that budget unbounded for internal callers.
type RecoveryLimits struct {
	MaxDecodedBytes uint64
	MaxFrames       uint64
	MaxWork         uint64
}

type recoveryBudget struct {
	limits RecoveryLimits
	bytes  uint64
	frames uint64
	work   uint64
	// ponytail: four-pointer dedup covers the state, two chain bases, and final state; overflow safely overcharges.
	states     [4]*persistedState
	stateCount uint8
}

func (budget *recoveryBudget) ChargeConstraintWork(work uint64) error {
	return budget.replayWork(work)
}

func (budget *recoveryBudget) ReserveConstraintBytes(bytes uint64) error {
	return budget.decodedBytes(bytes)
}

func (budget *recoveryBudget) ReleaseConstraintBytes(bytes uint64) {
	budget.bytes -= min(bytes, budget.bytes)
}

func (budget *recoveryBudget) ReservePageRead(work, bytes uint64) error {
	if err := budget.ChargeConstraintWork(work); err != nil {
		return err
	}
	return budget.ReserveConstraintBytes(bytes)
}

func (budget *recoveryBudget) ReleasePageRead(bytes uint64) {
	budget.ReleaseConstraintBytes(bytes)
}

func (budget *recoveryBudget) RemainingPageReadBytes() uint64 {
	if budget.limits.MaxDecodedBytes == 0 {
		return ^uint64(0)
	}
	if budget.bytes >= budget.limits.MaxDecodedBytes {
		return 0
	}
	return budget.limits.MaxDecodedBytes - budget.bytes
}

func (budget *recoveryBudget) withConstraintRecoveryDefaults() *recoveryBudget {
	if budget == nil {
		return &recoveryBudget{limits: defaultGraphConstraintRecoveryLimits()}
	}
	cloned := *budget
	if cloned.limits.MaxDecodedBytes == 0 {
		cloned.limits.MaxDecodedBytes = defaultConstraintRecoveryBytes
	}
	if cloned.limits.MaxWork == 0 {
		cloned.limits.MaxWork = defaultConstraintRecoveryWork
	}
	return &cloned
}

func (budget *recoveryBudget) add(kind string, used *uint64, limit, amount uint64) error {
	if limit != 0 && (*used > limit || amount > limit-*used) {
		return fmt.Errorf("%w: recovery %s exceeds %d", ErrLoadResourceLimit, kind, limit)
	}
	*used += amount
	return nil
}

func (budget *recoveryBudget) decodedBytes(amount uint64) error {
	return budget.add("decoded bytes", &budget.bytes, budget.limits.MaxDecodedBytes, amount)
}

func (budget *recoveryBudget) remainingDecodedBytes() uint64 {
	if budget.limits.MaxDecodedBytes == 0 {
		return ^uint64(0)
	}
	if budget.bytes >= budget.limits.MaxDecodedBytes {
		return 0
	}
	return budget.limits.MaxDecodedBytes - budget.bytes
}

func (budget *recoveryBudget) frame() error {
	return budget.add("WAL frame count", &budget.frames, budget.limits.MaxFrames, 1)
}

func (budget *recoveryBudget) replayWork(amount uint64) error {
	return budget.add("replay work", &budget.work, budget.limits.MaxWork, amount)
}

func (budget *recoveryBudget) replayState(state *persistedState) error {
	if state == nil {
		return nil
	}
	for index := uint8(0); index < budget.stateCount; index++ {
		if budget.states[index] == state {
			return nil
		}
	}
	if err := budget.replayWork(persistedStateWork(*state)); err != nil {
		return err
	}
	if budget.stateCount < uint8(len(budget.states)) {
		budget.states[budget.stateCount] = state
		budget.stateCount++
	}
	return nil
}

const (
	stateMagic              = "LATTICEDB"
	idsMagic                = "LATTICEIDS"
	storageVersion          = 2
	walHeaderSize           = 68
	legacyWALHeaderSize     = 64
	walHeaderChecksumAt     = 64
	walHeaderPrefixSize     = 12
	walDatabaseIDAt         = 32
	maxWALFrameBytes        = 1 << 30
	maxWALPayloadBytes      = maxWALFrameBytes - walHeaderSize
	maxStateFileBytes       = 1 << 30
	maxIDsFileBytes         = 64 << 10
	stateHeaderSize         = 64
	stateVersion            = 5
	constrainedStateVersion = 6
	jsonStateVersion        = 4
	legacyStateVersion      = 3
	walVersion              = 5
	constrainedWALVersion   = 6
	binaryWALVersion        = 4
	jsonWALVersion          = 3
	legacyWALVersion        = 2
	maxAppMetadataKeyBytes  = 1<<16 - 1
)

var walMagic = [8]byte{'L', 'D', 'B', 'W', 'A', 'L', '5', 0}
var binaryWALMagic = [8]byte{'L', 'D', 'B', 'W', 'A', 'L', '4', 0}
var jsonWALMagic = [8]byte{'L', 'D', 'B', 'W', 'A', 'L', '3', 0}
var legacyWALMagic = [8]byte{'L', 'D', 'B', 'W', 'A', 'L', '2', 0}
var stateBinaryMagic = [8]byte{'L', 'D', 'B', 'S', 'T', 'A', 'T', '5'}
var jsonStateBinaryMagic = [8]byte{'L', 'D', 'B', 'S', 'T', 'A', 'T', '4'}
var legacyStateBinaryMagic = [8]byte{'L', 'D', 'B', 'S', 'T', 'A', 'T', '3'}

type WALWriter struct {
	encodeValue   walPayload
	encodeDelta   persistedDelta
	encodeBuffer  bytes.Buffer
	encodeHeader  [walHeaderSize]byte
	file          *os.File
	tailSize      atomic.Int64
	fullSync      bool
	syncFn        func(*os.File) error
	writeFn       func(*os.File, []byte) (int, error)
	truncateFn    func(*os.File, int64) error
	cleanupSyncFn func(*os.File) error
}

func OpenWALWriter(dbPath string, fullSync bool, syncFn func(*os.File) error, writeFn func(*os.File, []byte) (int, error), truncateFn func(*os.File, int64) error, cleanupSyncFn func(*os.File) error) (*WALWriter, error) {
	return OpenWALWriterFiles(DirectoryDatabaseFiles(dbPath), fullSync, syncFn, writeFn, truncateFn, cleanupSyncFn)
}

func OpenWALWriterFiles(files DatabaseFiles, fullSync bool, syncFn func(*os.File) error, writeFn func(*os.File, []byte) (int, error), truncateFn func(*os.File, int64) error, cleanupSyncFn func(*os.File) error) (*WALWriter, error) {
	file, err := os.OpenFile(files.WAL, os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open WAL writer: %w", err)
	}
	var header [walHeaderSize]byte
	if _, err := file.ReadAt(header[:], 0); err != nil || !validSupportedWALHeader(header[:]) {
		_ = file.Close()
		return nil, errors.New("WAL writer requires current base snapshot")
	}
	offset, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("seek WAL writer: %w", err)
	}
	baseSize := int64(walHeaderSize) + int64(binary.BigEndian.Uint64(header[20:28]))
	if baseSize > offset {
		_ = file.Close()
		return nil, errors.New("WAL base snapshot is incomplete")
	}
	writer := &WALWriter{file: file, fullSync: fullSync, syncFn: syncFn, writeFn: writeFn, truncateFn: truncateFn, cleanupSyncFn: cleanupSyncFn}
	writer.tailSize.Store(offset - baseSize)
	return writer, nil
}

func (writer *WALWriter) AppendSnapshot(graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	snapshot, err := buildPersistedState(graph, nextNodeID, nextEdgeID, commitID)
	if err != nil {
		return err
	}
	return writer.appendBinary(snapshot.DatabaseID, snapshot.CommitID, walPayload{Kind: "snapshot", Snapshot: &snapshot})
}

func (writer *WALWriter) AppendDelta(graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, changes GraphDelta) error {
	delta, err := buildPersistedDelta(graph, nextNodeID, nextEdgeID, commitID, changes)
	if err != nil {
		return err
	}
	if writer == nil || writer.file == nil {
		return errors.New("WAL writer is closed")
	}
	writer.encodeDelta = delta
	defer func() { writer.encodeDelta = persistedDelta{} }()
	kind := "delta"
	if hasPropertyDelta(delta) {
		kind = "property_delta"
	}
	return writer.appendBinary(delta.DatabaseID, delta.CommitID, walPayload{Kind: kind, Delta: &writer.encodeDelta})
}

// The engine serializes WAL writes. Reuse small payload storage without
// retaining an unusually large transaction or snapshot for the writer lifetime.
func (writer *WALWriter) appendBinary(databaseID string, commitID uint64, value walPayload) error {
	if writer == nil || writer.file == nil {
		return errors.New("WAL writer is closed")
	}
	writer.encodeBuffer.Reset()
	writer.encodeValue = value
	defer func() {
		writer.encodeValue = walPayload{}
		if writer.encodeBuffer.Cap() > 64<<10 {
			writer.encodeBuffer = bytes.Buffer{}
		}
	}()
	if err := writeBinaryWALPayload(&writer.encodeBuffer, writer.encodeValue); err != nil {
		return fmt.Errorf("encode WAL %s: %w", value.Kind, err)
	}
	return writer.append(databaseID, commitID, writer.encodeBuffer.Bytes(), walPayloadRequiresFeatureMarker(value))
}

func (writer *WALWriter) append(databaseID string, commitID uint64, payload []byte, graphConstraints bool) error {
	if writer == nil || writer.file == nil {
		return errors.New("WAL writer is closed")
	}
	if err := validateWALPayloadSize(len(payload)); err != nil {
		return err
	}
	version := uint16(walVersion)
	if graphConstraints {
		version = constrainedWALVersion
	}
	if err := encodeWALHeaderFieldsIntoVersion(&writer.encodeHeader, databaseID, commitID, uint64(len(payload)), crc32.ChecksumIEEE(payload), version); err != nil {
		return err
	}
	offset, err := writer.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("locate WAL writer: %w", err)
	}
	if full, err := writer.write(writer.encodeHeader[:]); err != nil {
		if full {
			return fmt.Errorf("%w: write WAL header: %w", ErrCommitOutcomeUnknown, err)
		}
		return writer.writeFailure("header", err, offset)
	}
	if full, err := writer.write(payload); err != nil {
		if full {
			return fmt.Errorf("%w: write WAL payload: %w", ErrCommitOutcomeUnknown, err)
		}
		return writer.writeFailure("payload", err, offset)
	}
	if err := writer.sync(); err != nil {
		return fmt.Errorf("%w: sync WAL: %w", ErrCommitOutcomeUnknown, err)
	}
	writer.tailSize.Add(int64(len(writer.encodeHeader) + len(payload)))
	return nil
}

func (writer *WALWriter) write(data []byte) (bool, error) {
	var count int
	var err error
	if writer.writeFn != nil {
		count, err = writer.writeFn(writer.file, data)
	} else {
		count, err = writer.file.Write(data)
	}
	if err == nil && count != len(data) {
		err = io.ErrShortWrite
	}
	return count == len(data), err
}

func (writer *WALWriter) writeFailure(part string, writeErr error, offset int64) error {
	if cleanupErr := writer.truncateAndSync(offset); cleanupErr != nil {
		return fmt.Errorf("%w: write WAL %s: %w; cleanup: %w", ErrCommitOutcomeUnknown, part, writeErr, cleanupErr)
	}
	return fmt.Errorf("write WAL %s: %w", part, writeErr)
}

func (writer *WALWriter) truncateAndSync(offset int64) error {
	var err error
	if writer.truncateFn != nil {
		err = writer.truncateFn(writer.file, offset)
	} else {
		err = writer.file.Truncate(offset)
	}
	if err != nil {
		return fmt.Errorf("truncate failed WAL record: %w", err)
	}
	if _, err := writer.file.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek truncated WAL: %w", err)
	}
	if writer.cleanupSyncFn != nil {
		err = writer.cleanupSyncFn(writer.file)
	} else {
		err = writer.file.Sync()
	}
	if err != nil {
		return fmt.Errorf("sync truncated WAL: %w", err)
	}
	return nil
}

func (writer *WALWriter) sync() error {
	if writer.syncFn != nil {
		return writer.syncFn(writer.file)
	}
	if writer.fullSync {
		return writer.file.Sync()
	}
	return syncFileStandard(writer.file)
}

func (writer *WALWriter) Close() error {
	if writer == nil || writer.file == nil {
		return nil
	}
	err := writer.file.Close()
	writer.file = nil
	return err
}

func (writer *WALWriter) TailSize() (int64, error) {
	if writer == nil {
		return 0, errors.New("WAL writer is closed")
	}
	return writer.tailSize.Load(), nil
}

func (writer *WALWriter) MatchesPath(path string) (bool, error) {
	return writer.MatchesFiles(DirectoryDatabaseFiles(path))
}

func (writer *WALWriter) MatchesFiles(files DatabaseFiles) (bool, error) {
	if writer == nil || writer.file == nil {
		return false, errors.New("WAL writer is closed")
	}
	handle, err := writer.file.Stat()
	if err != nil {
		return false, err
	}
	current, err := os.Stat(files.WAL)
	if err != nil {
		return false, err
	}
	return os.SameFile(handle, current), nil
}

func LoadGraphState(dbPath string) (*GraphState, uint64, uint64, uint64, error) {
	return LoadGraphStateFilesContext(context.Background(), DirectoryDatabaseFiles(dbPath), maxStateFileBytes, ^uint64(0), ^uint64(0))
}

// SerializeGraphState returns the checkpoint representation used for persisted databases.
func SerializeGraphState(graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) ([]byte, error) {
	if err := ensureDatabaseID(graph); err != nil {
		return nil, err
	}
	var payload bytes.Buffer
	checksum := crc32.NewIEEE()
	if err := writePersistedStateBinary(io.MultiWriter(&payload, checksum), graph, nextNodeID, nextEdgeID, commitID); err != nil {
		return nil, err
	}
	header, err := encodeStateHeaderForGraph(graph, commitID, uint64(payload.Len()), checksum.Sum32())
	if err != nil {
		return nil, err
	}
	return append(header[:], payload.Bytes()...), nil
}

// DeserializeGraphState decodes bytes returned by SerializeGraphState.
func DeserializeGraphState(data []byte, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64) (*GraphState, uint64, uint64, uint64, error) {
	return DeserializeGraphStateWithRecoveryLimits(data, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes, RecoveryLimits{})
}

// DeserializeGraphStateWithRecoveryLimits decodes a standalone checkpoint with cumulative recovery budgets.
func DeserializeGraphStateWithRecoveryLimits(data []byte, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64, limits RecoveryLimits) (*GraphState, uint64, uint64, uint64, error) {
	if len(data) < stateHeaderSize {
		return nil, 0, 0, 0, errors.New("invalid state header")
	}
	header := data[:stateHeaderSize]
	if !validStateHeader(header) {
		return nil, 0, 0, 0, errors.New("invalid state header")
	}
	payloadLength := binary.BigEndian.Uint64(header[20:28])
	if payloadLength > maxStateFileBytes-stateHeaderSize || payloadLength > maxCanonicalBytes || payloadLength > uint64(^uint(0)>>1) {
		return nil, 0, 0, 0, fmt.Errorf("%w: state payload exceeds size limit", ErrLoadResourceLimit)
	}
	if payloadLength != uint64(len(data)-stateHeaderSize) {
		return nil, 0, 0, 0, errors.New("state payload length mismatch")
	}
	payload := data[stateHeaderSize:]
	budget := &recoveryBudget{limits: limits}
	if err := budget.decodedBytes(payloadLength); err != nil {
		return nil, 0, 0, 0, err
	}
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(header[28:32]) {
		return nil, 0, 0, 0, errors.New("state checksum mismatch")
	}

	var snapshot persistedState
	version := binary.BigEndian.Uint16(header[8:10])
	if version == stateVersion || version == constrainedStateVersion {
		decoded, err := decodeBinaryStatePayload(bytes.NewReader(payload), payloadLength, maxCanonicalBytes)
		if err != nil {
			return nil, 0, 0, 0, fmt.Errorf("decode binary state payload: %w", err)
		}
		snapshot = *decoded
	} else if err := json.Unmarshal(payload, &snapshot); err != nil {
		return nil, 0, 0, 0, fmt.Errorf("decode state payload: %w", err)
	}
	if err := validatePersistedGraphConstraintsVersion(snapshot.AppMetadata, version == constrainedStateVersion); err != nil {
		return nil, 0, 0, 0, err
	}
	if snapshot.DatabaseID != string(header[32:64]) || snapshot.CommitID != binary.BigEndian.Uint64(header[12:20]) {
		return nil, 0, 0, 0, errors.New("state header metadata mismatch")
	}
	if err := budget.replayWork(persistedStateWork(snapshot)); err != nil {
		return nil, 0, 0, 0, err
	}
	graph, nextNodeID, nextEdgeID, commitID, err := decodePersistedStateContext(context.Background(), snapshot, maxDerivedWork, maxDerivedBytes)
	if err == nil {
		err = validateRecoveredGraphConstraints(context.Background(), graph, budget.withConstraintRecoveryDefaults())
	}
	return graph, nextNodeID, nextEdgeID, commitID, err
}

func LoadGraphStateContext(ctx context.Context, dbPath string, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64) (*GraphState, uint64, uint64, uint64, error) {
	return LoadGraphStateFilesContext(ctx, DirectoryDatabaseFiles(dbPath), maxCanonicalBytes, maxDerivedWork, maxDerivedBytes)
}

func LoadGraphStateFilesContext(ctx context.Context, files DatabaseFiles, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64) (*GraphState, uint64, uint64, uint64, error) {
	return LoadGraphStateFilesContextWithRecoveryLimits(ctx, files, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes, RecoveryLimits{})
}

// LoadGraphStateFilesContextWithRecoveryLimits loads state with cumulative recovery budgets.
func LoadGraphStateFilesContextWithRecoveryLimits(ctx context.Context, files DatabaseFiles, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64, limits RecoveryLimits) (*GraphState, uint64, uint64, uint64, error) {
	graph, nextNodeID, nextEdgeID, commitID, _, err := LoadGraphStateFilesContextWithRecoveryLimitsAndWALAppendReady(ctx, files, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes, limits)
	return graph, nextNodeID, nextEdgeID, commitID, err
}

// LoadGraphStateFilesContextWithRecoveryLimitsAndWALAppendReady loads state
// with cumulative recovery budgets and reports whether its active WAL ended on
// a complete current-format frame boundary.
func LoadGraphStateFilesContextWithRecoveryLimitsAndWALAppendReady(ctx context.Context, files DatabaseFiles, maxCanonicalBytes, maxDerivedWork, maxDerivedBytes uint64, limits RecoveryLimits) (*GraphState, uint64, uint64, uint64, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := &recoveryBudget{limits: limits}
	snapshot, snapshotErr := loadCheckpointSnapshotFilesContextWithRecoveryBudget(ctx, files, maxCanonicalBytes, budget)
	if errors.Is(snapshotErr, ErrLoadResourceLimit) || errors.Is(snapshotErr, errUnsupportedStorageFormat) {
		return nil, 0, 0, 0, false, snapshotErr
	}
	base := snapshot
	if snapshot != nil {
		if err := budget.replayState(snapshot); err != nil {
			return nil, 0, 0, 0, false, err
		}
	}
	walBase, baseErr := loadWALBaseSnapshotFilesContextWithBaseAndRecoveryBudget(ctx, files, maxCanonicalBytes, base, budget)
	if errors.Is(baseErr, ErrLoadResourceLimit) {
		return nil, 0, 0, 0, false, baseErr
	}
	if baseErr == nil {
		if base == nil || walBase.CommitID >= base.CommitID {
			base = walBase
		}
	} else if !errors.Is(baseErr, os.ErrNotExist) {
		return nil, 0, 0, 0, false, baseErr
	}
	walSnapshot, walAppendReady, walErr := loadLatestWALSnapshotFilesContextWithBaseAndRecoveryBudgetAndAppendReady(ctx, files, maxCanonicalBytes, base, budget)
	if walSnapshot == nil && walErr != nil && !errors.Is(walErr, os.ErrNotExist) {
		return nil, 0, 0, 0, false, walErr
	}

	var chosen *persistedState
	if err := validateRecoveryDatabaseIDs(snapshot, walBase, walSnapshot); err != nil {
		return nil, 0, 0, 0, false, err
	}
	for _, candidate := range []*persistedState{snapshot, base, walSnapshot} {
		if candidate != nil && (chosen == nil || candidate.CommitID > chosen.CommitID) {
			chosen = candidate
		}
	}
	if chosen == nil {
		if !errors.Is(snapshotErr, os.ErrNotExist) || !errors.Is(walErr, os.ErrNotExist) {
			return nil, 0, 0, 0, false, errors.Join(snapshotErr, walErr)
		}
		return nil, 0, 0, 0, false, os.ErrNotExist
	}

	if err := budget.replayState(chosen); err != nil {
		return nil, 0, 0, 0, false, err
	}
	graph, nextNodeID, nextEdgeID, commitID, err := decodePersistedStateContext(ctx, *chosen, maxDerivedWork, maxDerivedBytes)
	if err == nil {
		err = validateRecoveredGraphConstraints(ctx, graph, budget.withConstraintRecoveryDefaults())
	}
	return graph, nextNodeID, nextEdgeID, commitID, walAppendReady, err
}

func persistedStreamsWork(streams persistedStreams) uint64 {
	work := uint64(len(streams.Offsets))
	for _, stream := range streams.Streams {
		work = addSaturated(work, uint64(len(stream.Records))+1)
	}
	return work
}

func persistedStateWork(state persistedState) uint64 {
	work := uint64(len(state.AppMetadata))
	work = addSaturated(work, uint64(len(state.Nodes)))
	work = addSaturated(work, uint64(len(state.Edges)))
	work = addSaturated(work, uint64(len(state.FTS)))
	work = addSaturated(work, uint64(len(state.NodeIndexes)))
	work = addSaturated(work, uint64(len(state.EdgeIndexes)))
	return addSaturated(work, persistedStreamsWork(state.Streams))
}

func validateRecoveryDatabaseIDs(candidates ...*persistedState) error {
	var databaseID string
	for _, candidate := range candidates {
		if candidate == nil || candidate.DatabaseID == "" {
			continue
		}
		if databaseID == "" {
			databaseID = candidate.DatabaseID
			continue
		}
		if candidate.DatabaseID != databaseID {
			return errors.New("checkpoint and WAL database IDs differ")
		}
	}
	return nil
}

func persistedDeltaWork(delta persistedDelta) uint64 {
	work := uint64(len(delta.UpsertNodes) + len(delta.DeleteNodes) + len(delta.UpsertEdges) + len(delta.DeleteEdges))
	work = addSaturated(work, uint64(len(delta.UpsertFTS)+len(delta.DeleteFTS)+len(delta.AppMetadata)))
	work = addSaturated(work, uint64(len(delta.StreamOperations)+len(delta.CreateNodeIndexes)+len(delta.DropNodeIndexes)+len(delta.CreateEdgeIndexes)+len(delta.DropEdgeIndexes)))
	if delta.Streams != nil {
		work = addSaturated(work, persistedStreamsWork(*delta.Streams))
	}
	return work
}

func loadWALBaseSnapshotContext(ctx context.Context, dbPath string, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadWALBaseSnapshotFilesContext(ctx, DirectoryDatabaseFiles(dbPath), maxCanonicalBytes)
}

func loadWALBaseSnapshotFilesContext(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadWALBaseSnapshotFilesContextWithRecoveryBudget(ctx, files, maxCanonicalBytes, &recoveryBudget{})
}

func loadWALBaseSnapshotFilesContextWithRecoveryBudget(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, budget *recoveryBudget) (*persistedState, error) {
	return loadWALBaseSnapshotFilesContextWithBaseAndRecoveryBudget(ctx, files, maxCanonicalBytes, nil, budget)
}

func loadWALBaseSnapshotFilesContextWithBaseAndRecoveryBudget(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, base *persistedState, budget *recoveryBudget) (*persistedState, error) {
	file, err := os.Open(files.WALBase)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return loadLatestWALV2ContextWithRecoveryBudget(ctx, file, maxCanonicalBytes, base, budget)
}

var databaseTempKinds = []string{"state-payload", "snapshot-payload", "state", "wal-payload", "wal", "ids", "checkpoint", "vector-cache"}

func databaseTempPattern(files DatabaseFiles, kind string) string {
	token := sha256.Sum256([]byte(filepath.Base(files.State)))
	return ".latticedb-" + hex.EncodeToString(token[:]) + "-" + kind + "-*.tmp"
}

// DatabaseTempPattern scopes a temporary file pattern to one database.
func DatabaseTempPattern(files DatabaseFiles, kind string) string {
	return databaseTempPattern(files, kind)
}

// DatabaseTempPrefixes returns the path prefixes reserved for checkpoint
// staging files. Directory-backed databases also own the legacy prefixes.
func DatabaseTempPrefixes(files DatabaseFiles, includeLegacy bool) []string {
	prefixes := make([]string, 0, len(databaseTempKinds)*2)
	for _, kind := range databaseTempKinds {
		prefixes = append(prefixes, filepath.Join(files.Directory, strings.TrimSuffix(databaseTempPattern(files, kind), "*.tmp")))
		if includeLegacy {
			prefixes = append(prefixes, filepath.Join(files.Directory, "."+kind+"-"))
		}
	}
	return prefixes
}

// CleanupDatabaseTempFiles removes checkpoint files abandoned by a crashed writer.
// Legacy generic names are safe only for directory-backed databases, whose lock owns the directory.
func CleanupDatabaseTempFiles(files DatabaseFiles, includeLegacy bool) error {
	entries, err := os.ReadDir(files.Directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	prefixes := make([]string, 0, len(databaseTempKinds)*2)
	for _, kind := range databaseTempKinds {
		prefixes = append(prefixes, strings.TrimSuffix(databaseTempPattern(files, kind), "*.tmp"))
		if includeLegacy {
			prefixes = append(prefixes, "."+kind+"-")
		}
	}
	removed := false
	checkpointPrefix := strings.TrimSuffix(databaseTempPattern(files, "checkpoint"), "*.tmp")
	for _, entry := range entries {
		if !slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(entry.Name(), prefix) }) {
			continue
		}
		if entry.IsDir() {
			if !strings.HasPrefix(entry.Name(), checkpointPrefix) {
				continue
			}
			if err := os.RemoveAll(filepath.Join(files.Directory, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			removed = true
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".tmp") {
			continue
		}
		if err := os.Remove(filepath.Join(files.Directory, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		removed = true
	}
	if removed {
		return syncDirectory(files.Directory)
	}
	return nil
}

func CheckpointGraphState(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return CheckpointGraphStateFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID)
}

func CheckpointGraphStateFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return checkpointGraphStateFiles(files, graph, nextNodeID, nextEdgeID, commitID, false)
}

func CreateCheckpointGraphStateFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return checkpointGraphStateFiles(files, graph, nextNodeID, nextEdgeID, commitID, true)
}

func checkpointGraphStateFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, noReplace bool) error {
	return checkpointGraphStateFilesContext(context.Background(), files, graph, nextNodeID, nextEdgeID, commitID, noReplace)
}

func checkpointGraphStateFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID, nextEdgeID, commitID uint64, noReplace bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return fmt.Errorf("create db directory: %w", err)
	}

	if err := ensureDatabaseID(graph); err != nil {
		return err
	}
	payload, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "state-payload"))
	if err != nil {
		return fmt.Errorf("create temp state payload: %w", err)
	}
	payloadPath := payload.Name()
	defer os.Remove(payloadPath)
	defer payload.Close()
	checksum := crc32.NewIEEE()
	if err := writePersistedStateBinaryContext(ctx, io.MultiWriter(payload, checksum), graph, nextNodeID, nextEdgeID, commitID); err != nil {
		return err
	}
	if _, err := payload.Seek(0, io.SeekStart); err != nil {
		return err
	}

	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "state"))
	if err != nil {
		return fmt.Errorf("create temp state: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	info, err := payload.Stat()
	if err != nil {
		_ = temp.Close()
		return err
	}
	header, err := encodeStateHeaderForGraph(graph, commitID, uint64(info.Size()), checksum.Sum32())
	if err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(header[:]); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := io.Copy(contextWriter{ctx: ctx, Writer: temp}, &contextReader{ctx: ctx, reader: payload}); err != nil {
		_ = temp.Close()
		return err
	}
	if err := syncAndClose(temp); err != nil {
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if noReplace {
		if err := os.Link(tempPath, files.State); err != nil {
			return fmt.Errorf("publish temp state: %w", err)
		}
		if err := syncDirectory(files.Directory); err != nil {
			return rollbackCreatedState(files, tempPath, err)
		}
		if err := os.Remove(tempPath); err != nil {
			return rollbackCreatedState(files, tempPath, fmt.Errorf("remove linked temp state: %w", err))
		}
		if err := syncDirectory(files.Directory); err != nil {
			return rollbackCreatedState(files, tempPath, err)
		}
		return nil
	} else if err := os.Rename(tempPath, files.State); err != nil {
		return fmt.Errorf("rename temp state: %w", err)
	}
	return syncDirectory(files.Directory)
}

func rollbackCreatedState(files DatabaseFiles, tempPath string, cause error) error {
	var cleanupErrs []error
	for _, path := range []string{files.State, tempPath} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			cleanupErrs = append(cleanupErrs, err)
		}
	}
	cleanupErrs = append(cleanupErrs, syncDirectory(files.Directory))
	return errors.Join(append([]error{cause}, cleanupErrs...)...)
}

func CheckpointGraphStateAndWAL(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return CheckpointGraphStateAndWALFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID)
}

func CheckpointGraphStateAndWALFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return checkpointGraphStateAndWALFiles(files, graph, nextNodeID, nextEdgeID, commitID, 0, nil)
}

// CheckpointGraphStateAndWALFilesContext observes cancellation while building
// the replacement checkpoint and before publication begins. Once a state file
// rename starts, it finishes the ordered durable publication.
func CheckpointGraphStateAndWALFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return checkpointGraphStateAndWALFilesContext(ctx, files, graph, nextNodeID, nextEdgeID, commitID, 0, nil)
}

// CheckpointGraphStateAndCompactWAL avoids mirroring a checkpoint larger than
// maxWALBytes into wal.log; later deltas replay from the durable checkpoint.
func CheckpointGraphStateAndCompactWAL(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, maxWALBytes uint64) error {
	return CheckpointGraphStateAndCompactWALFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID, maxWALBytes)
}

func CheckpointGraphStateAndCompactWALFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, maxWALBytes uint64) error {
	return checkpointGraphStateAndWALFiles(files, graph, nextNodeID, nextEdgeID, commitID, maxWALBytes, nil)
}

type CheckpointFault func(stage string, afterSideEffect bool) error

// PreparedCheckpoint contains durable checkpoint files written into a private
// staging directory. Its contents are safe to build while the live WAL is in
// use; PublishCheckpointFiles only swaps the completed files into place.
type PreparedCheckpoint struct {
	staging string
	files   DatabaseFiles
}

// PrepareCheckpointStateFiles performs only the state serialization and fsync
// work for a checkpoint. The active WAL is rotated separately by the engine,
// so publishing this candidate never replaces a WAL containing newer commits.
func PrepareCheckpointStateFiles(files DatabaseFiles, graph *GraphState, nextNodeID, nextEdgeID, commitID uint64) (*PreparedCheckpoint, error) {
	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return nil, err
	}
	prefix := strings.TrimSuffix(databaseTempPattern(files, "checkpoint"), "*.tmp")
	staging, err := os.MkdirTemp(files.Directory, prefix)
	if err != nil {
		return nil, fmt.Errorf("create checkpoint staging directory: %w", err)
	}
	stagedFiles := DirectoryDatabaseFiles(staging)
	if err := CheckpointGraphStateFiles(stagedFiles, graph, nextNodeID, nextEdgeID, commitID); err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	return &PreparedCheckpoint{staging: staging, files: stagedFiles}, nil
}

// PublishCheckpointStateFiles atomically installs a prepared state file,
// leaving the caller's active WAL untouched.
func (prepared *PreparedCheckpoint) PublishCheckpointStateFiles(files DatabaseFiles) error {
	return prepared.PublishCheckpointStateFilesWithFault(files, nil)
}

// PublishCheckpointStateFilesWithFault is the state-only form of prepared
// checkpoint publication used by the background checkpoint protocol.
func (prepared *PreparedCheckpoint) PublishCheckpointStateFilesWithFault(files DatabaseFiles, fault CheckpointFault) error {
	if prepared == nil || prepared.staging == "" {
		return errors.New("checkpoint preparation is empty")
	}
	if err := runCheckpointFault(fault, "state-rename", false); err != nil {
		return err
	}
	if err := os.Rename(prepared.files.State, files.State); err != nil {
		return fmt.Errorf("publish checkpoint state: %w", err)
	}
	if err := runCheckpointFault(fault, "state-rename", true); err != nil {
		return err
	}
	return syncCheckpointDirectory(files.Directory, "state", fault)
}

// PrepareCheckpointFiles performs the serialization and fsync work for a
// checkpoint without touching any live database file.
func PrepareCheckpointFiles(files DatabaseFiles, graph *GraphState, nextNodeID, nextEdgeID, commitID uint64) (*PreparedCheckpoint, error) {
	return prepareCheckpointFilesContext(context.Background(), files, graph, nextNodeID, nextEdgeID, commitID)
}

// PrepareCheckpointFilesContext writes a private checkpoint candidate and
// observes cancellation while serializing it. It never changes live files.
func PrepareCheckpointFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID, nextEdgeID, commitID uint64) (*PreparedCheckpoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return prepareCheckpointFilesContext(ctx, files, graph, nextNodeID, nextEdgeID, commitID)
}

func prepareCheckpointFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID, nextEdgeID, commitID uint64) (*PreparedCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return nil, err
	}
	prefix := strings.TrimSuffix(databaseTempPattern(files, "checkpoint"), "*.tmp")
	staging, err := os.MkdirTemp(files.Directory, prefix)
	if err != nil {
		return nil, fmt.Errorf("create checkpoint staging directory: %w", err)
	}
	stagedFiles := DirectoryDatabaseFiles(staging)
	// Keep the candidate self-contained. Publishing a separately generated
	// WAL base introduces a crash window where state and WAL can refer to
	// different bases; the live WAL remains untouched until publication.
	if err := writeCheckpointGraphStateAndWALFilesContext(ctx, stagedFiles, graph, nextNodeID, nextEdgeID, commitID, 0, nil, true); err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	if err := rewriteWALStatePayloadContext(ctx, stagedFiles, nil, graph.DatabaseID, commitID, nil, stagedFiles.WALBase); err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	return &PreparedCheckpoint{staging: staging, files: stagedFiles}, nil
}

// RotateWALFiles advances the active WAL to a durable base segment and starts
// a new active segment at commitID. The caller must hold the engine writer
// lock and close the current WAL writer before invoking it.
func RotateWALFiles(files DatabaseFiles, databaseID string, commitID uint64) error {
	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return err
	}
	if _, err := os.Stat(files.WALBase); err == nil {
		return errors.New("WAL base already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Rename(files.WAL, files.WALBase); err != nil {
		return fmt.Errorf("rotate WAL to base: %w", err)
	}
	if err := syncDirectory(files.Directory); err != nil {
		return fmt.Errorf("sync rotated WAL base: %w", err)
	}
	if err := rewriteWALStatePayload(files, nil, databaseID, commitID, nil, files.WAL); err != nil {
		return fmt.Errorf("create rotated WAL marker: %w", err)
	}
	return nil
}

// WALFilesHaveCheckpointMarker reports whether the active WAL begins with a
// checkpoint marker. Such a marker makes a leftover wal.base redundant.
func WALFilesHaveCheckpointMarker(files DatabaseFiles) (bool, error) {
	file, err := os.Open(files.WAL)
	if err != nil {
		return false, err
	}
	defer file.Close()
	var headerBuffer [walHeaderSize]byte
	header, err := readWALHeader(file, &headerBuffer)
	if err != nil {
		return false, err
	}
	if !validWALHeader(header) {
		return false, errors.New("invalid WAL header")
	}
	payloadLength := binary.BigEndian.Uint64(header[20:28])
	if payloadLength > maxWALFrameBytes || payloadLength > uint64(^uint(0)>>1) {
		return false, errors.New("WAL frame exceeds size limit")
	}
	payload := make([]byte, int(payloadLength))
	if _, err := io.ReadFull(file, payload); err != nil {
		return false, err
	}
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(header[28:32]) {
		return false, errors.New("WAL checksum mismatch")
	}
	var wrapper walPayload
	if err := decodeWALPayloadBytes(context.Background(), header, payload, maxWALFrameBytes, &wrapper); err != nil {
		return false, err
	}
	return wrapper.Kind == "checkpoint", nil
}

// RemoveWALBaseFiles removes a completed rotation base and durably records
// that removal in the database directory.
func RemoveWALBaseFiles(files DatabaseFiles) error {
	if err := os.Remove(files.WALBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDirectory(files.Directory)
}

// PublishCheckpointFiles atomically installs a prepared checkpoint. Callers
// must serialize this operation with WAL writers and hold their writer lock.
func (prepared *PreparedCheckpoint) PublishCheckpointFiles(files DatabaseFiles) error {
	return prepared.PublishCheckpointFilesWithFault(files, nil)
}

// PublishCheckpointFilesWithFault atomically installs a prepared checkpoint
// using the same deterministic fault stages as synchronous checkpoints.
func (prepared *PreparedCheckpoint) PublishCheckpointFilesWithFault(files DatabaseFiles, fault CheckpointFault) error {
	if prepared == nil || prepared.staging == "" {
		return errors.New("checkpoint preparation is empty")
	}
	if err := runCheckpointFault(fault, "wal-snapshot-rename", false); err != nil {
		return err
	}
	if err := os.Rename(prepared.files.WAL, files.WAL); err != nil {
		return fmt.Errorf("publish checkpoint snapshot WAL: %w", err)
	}
	if err := runCheckpointFault(fault, "wal-snapshot-rename", true); err != nil {
		return err
	}
	if err := syncCheckpointDirectory(files.Directory, "wal-snapshot", fault); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "state-rename", false); err != nil {
		return err
	}
	if err := os.Rename(prepared.files.State, files.State); err != nil {
		return fmt.Errorf("publish checkpoint state: %w", err)
	}
	if err := runCheckpointFault(fault, "state-rename", true); err != nil {
		return err
	}
	if err := syncCheckpointDirectory(files.Directory, "state", fault); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "wal-marker-rename", false); err != nil {
		return err
	}
	if err := os.Rename(prepared.files.WALBase, files.WAL); err != nil {
		return fmt.Errorf("publish checkpoint marker WAL: %w", err)
	}
	if err := runCheckpointFault(fault, "wal-marker-rename", true); err != nil {
		return err
	}
	if err := syncCheckpointDirectory(files.Directory, "wal-marker", fault); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "wal-base-remove", false); err != nil {
		return err
	}
	if err := os.Remove(files.WALBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove checkpoint WAL base: %w", err)
	}
	if err := runCheckpointFault(fault, "wal-base-remove", true); err != nil {
		return err
	}
	if err := syncCheckpointDirectory(files.Directory, "wal-base", fault); err != nil {
		return err
	}
	return nil
}

// Cleanup removes the private staging directory and is safe after a partial
// publish; live files are never within this directory.
func (prepared *PreparedCheckpoint) Cleanup() error {
	if prepared == nil || prepared.staging == "" {
		return nil
	}
	err := os.RemoveAll(prepared.staging)
	prepared.staging = ""
	return err
}

func CheckpointGraphStateAndWALWithFault(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, fault CheckpointFault) error {
	return checkpointGraphStateAndWALFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID, 0, fault)
}

func checkpointGraphStateAndWALFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, maxWALBytes uint64, fault CheckpointFault) error {
	return checkpointGraphStateAndWALFilesContext(context.Background(), files, graph, nextNodeID, nextEdgeID, commitID, maxWALBytes, fault)
}

func checkpointGraphStateAndWALFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, maxWALBytes uint64, fault CheckpointFault) error {
	return writeCheckpointGraphStateAndWALFilesContext(ctx, files, graph, nextNodeID, nextEdgeID, commitID, maxWALBytes, fault, false)
}

// Private staging files remain cancelable after their state file is written.
// Live files must finish the WAL rewrite after state publication has started.
func writeCheckpointGraphStateAndWALFilesContext(ctx context.Context, files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, maxWALBytes uint64, fault CheckpointFault, privateFiles bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return err
	}
	if err := ensureDatabaseID(graph); err != nil {
		return err
	}
	payload, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "snapshot-payload"))
	if err != nil {
		return err
	}
	payloadPath := payload.Name()
	defer os.Remove(payloadPath)
	defer payload.Close()
	checksum := crc32.NewIEEE()
	if err := writePersistedStateBinaryContext(ctx, io.MultiWriter(payload, checksum), graph, nextNodeID, nextEdgeID, commitID); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := publishStatePayloadContext(ctx, files, payload, graph.DatabaseID, commitID, checksum.Sum32(), fault, GraphConstraintsPresent(graph)); err != nil {
		return err
	}
	walCtx := context.Background()
	if privateFiles {
		walCtx = ctx
	}
	if info, err := payload.Stat(); err != nil {
		return err
	} else if maxWALBytes != 0 && uint64(info.Size()) > maxWALBytes {
		if err := rewriteWALStatePayloadContext(walCtx, files, payload, graph.DatabaseID, commitID, fault, files.WALBase, GraphConstraintsPresent(graph)); err != nil {
			return err
		}
		return rewriteWALStatePayloadContext(walCtx, files, nil, graph.DatabaseID, commitID, fault, files.WAL)
	}
	if err := rewriteWALStatePayloadContext(walCtx, files, payload, graph.DatabaseID, commitID, fault, files.WAL, GraphConstraintsPresent(graph)); err != nil {
		return err
	}
	if err := os.Remove(files.WALBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

type contextWriter struct {
	ctx context.Context
	io.Writer
}

func (writer contextWriter) Write(data []byte) (int, error) {
	if err := writer.ctx.Err(); err != nil {
		return 0, err
	}
	written := 0
	for len(data) != 0 {
		if err := writer.ctx.Err(); err != nil {
			return written, err
		}
		chunk := data[:min(len(data), 64<<10)]
		n, err := writer.Writer.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
		if n != len(chunk) {
			return written, io.ErrShortWrite
		}
		data = data[n:]
	}
	return written, nil
}

func publishStatePayloadContext(ctx context.Context, files DatabaseFiles, payload *os.File, databaseID string, commitID uint64, checksum uint32, fault CheckpointFault, graphConstraints bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := payload.Stat()
	if err != nil {
		return err
	}
	header, err := encodeStateHeaderVersion(databaseID, commitID, uint64(info.Size()), checksum, stateVersionForGraphConstraints(graphConstraints))
	if err != nil {
		return err
	}
	if _, err := payload.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "state-create", false); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "state"))
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := runCheckpointFault(fault, "state-create", true); err != nil {
		_ = temp.Close()
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := runCheckpointFault(fault, "state-write", false); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(header[:]); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := io.Copy(contextWriter{ctx: ctx, Writer: temp}, &contextReader{ctx: ctx, reader: payload}); err != nil {
		_ = temp.Close()
		return err
	}
	if err := runCheckpointFault(fault, "state-write", true); err != nil {
		_ = temp.Close()
		return err
	}
	if err := syncCloseCheckpointFile(temp, "state", fault); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "state-rename", false); err != nil {
		return err
	}
	if err := os.Rename(tempPath, files.State); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "state-rename", true); err != nil {
		return err
	}
	return syncCheckpointDirectory(files.Directory, "state", fault)
}

func rewriteWALStatePayload(files DatabaseFiles, statePayload *os.File, databaseID string, commitID uint64, fault CheckpointFault, targetPath string) error {
	return rewriteWALStatePayloadContext(context.Background(), files, statePayload, databaseID, commitID, fault, targetPath)
}

func rewriteWALStatePayloadContext(ctx context.Context, files DatabaseFiles, statePayload *os.File, databaseID string, commitID uint64, fault CheckpointFault, targetPath string, constrained ...bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "wal-payload"))
	if err != nil {
		return err
	}
	payloadPath := payload.Name()
	defer os.Remove(payloadPath)
	defer payload.Close()
	checksum := crc32.NewIEEE()
	output := io.MultiWriter(payload, checksum)
	if statePayload == nil {
		if _, err := output.Write([]byte{binaryWALCheckpoint}); err != nil {
			return err
		}
	} else {
		if _, err := statePayload.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if _, err := output.Write([]byte{binaryWALSnapshot}); err != nil {
			return err
		}
		if _, err := io.Copy(contextWriter{ctx: ctx, Writer: output}, &contextReader{ctx: ctx, reader: statePayload}); err != nil {
			return err
		}
	}
	info, err := payload.Stat()
	if err != nil {
		return err
	}
	version := uint16(walVersion)
	if statePayload != nil && len(constrained) != 0 && constrained[0] {
		version = constrainedWALVersion
	}
	header, err := encodeWALHeaderFieldsVersion(databaseID, commitID, uint64(info.Size()), checksum.Sum32(), version)
	if err != nil {
		return err
	}
	if _, err := payload.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "wal-create", false); err != nil {
		return err
	}
	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "wal"))
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := runCheckpointFault(fault, "wal-create", true); err != nil {
		_ = temp.Close()
		return err
	}
	if err := runCheckpointFault(fault, "wal-write", false); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(header[:]); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := io.Copy(contextWriter{ctx: ctx, Writer: temp}, &contextReader{ctx: ctx, reader: payload}); err != nil {
		_ = temp.Close()
		return err
	}
	if err := runCheckpointFault(fault, "wal-write", true); err != nil {
		_ = temp.Close()
		return err
	}
	if err := syncCloseCheckpointFile(temp, "wal", fault); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "wal-rename", false); err != nil {
		return err
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "wal-rename", true); err != nil {
		return err
	}
	return syncCheckpointDirectory(files.Directory, "wal", fault)
}

func runCheckpointFault(fault CheckpointFault, stage string, after bool) error {
	if fault == nil {
		return nil
	}
	return fault(stage, after)
}

func syncCloseCheckpointFile(file *os.File, prefix string, fault CheckpointFault) error {
	if err := runCheckpointFault(fault, prefix+"-sync", false); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := runCheckpointFault(fault, prefix+"-sync", true); err != nil {
		_ = file.Close()
		return err
	}
	if err := runCheckpointFault(fault, prefix+"-close", false); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return runCheckpointFault(fault, prefix+"-close", true)
}

func syncCheckpointDirectory(dbPath, prefix string, fault CheckpointFault) error {
	if err := runCheckpointFault(fault, prefix+"-dir-sync", false); err != nil {
		return err
	}
	if err := syncDirectory(dbPath); err != nil {
		return err
	}
	return runCheckpointFault(fault, prefix+"-dir-sync", true)
}

func writePersistedStateJSON(output io.Writer, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	if nextNodeID == 0 {
		nextNodeID = 1
	}
	if nextEdgeID == 0 {
		nextEdgeID = 1
	}
	if err := ValidateIDHighWater(nextNodeID); err != nil {
		return err
	}
	if err := ValidateIDHighWater(nextEdgeID); err != nil {
		return err
	}
	for nodeID, node := range graph.Nodes.Ordered() {
		if node == nil || node.ID != nodeID {
			return fmt.Errorf("node key %d does not match record", nodeID)
		}
		if node == nil {
			return fmt.Errorf("node %d does not exist", nodeID)
		}
		if node.ID != nodeID {
			return fmt.Errorf("node key %d does not match record ID %d", nodeID, node.ID)
		}
		if err := ValidateEntityID(node.ID); err != nil {
			return err
		}
	}
	for edgeID, edge := range graph.Edges.Ordered() {
		if edge == nil || edge.ID != edgeID {
			return fmt.Errorf("edge key %d does not match record", edgeID)
		}
		if edge == nil {
			return fmt.Errorf("edge %d does not exist", edgeID)
		}
		if edge.ID != edgeID {
			return fmt.Errorf("edge key %d does not match record ID %d", edgeID, edge.ID)
		}
		for _, id := range []uint64{edge.ID, edge.SourceID, edge.TargetID} {
			if err := ValidateEntityID(id); err != nil {
				return err
			}
		}
	}
	for nodeID, record := range graph.FTS.All() {
		if err := ValidateEntityID(nodeID); err != nil {
			return err
		}
		if record == nil {
			return fmt.Errorf("FTS record %d is nil", nodeID)
		}
	}
	metadata, err := buildPersistedAppMetadata(graph.AppMetadata)
	if err != nil {
		return err
	}
	metadataData, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(output, `{"database_id":%q,"vector_dimensions":%d,"commit_id":%d,"next_node_id":%d,"next_edge_id":%d,"app_metadata":`, graph.DatabaseID, graph.VectorDimensions, commitID, nextNodeID, nextEdgeID); err != nil {
		return err
	}
	if _, err := output.Write(metadataData); err != nil {
		return err
	}
	if _, err := io.WriteString(output, `,"nodes":[`); err != nil {
		return err
	}
	firstNode := true
	for _, node := range graph.Nodes.Ordered() {
		if !firstNode {
			if _, err := io.WriteString(output, ","); err != nil {
				return err
			}
		}
		firstNode = false
		if err := ValidateCreateLabels(node.Labels); err != nil {
			return fmt.Errorf("node %d labels: %w", node.ID, err)
		}
		properties, err := encodePropertyStorage(node.Properties)
		if err != nil {
			return err
		}
		data, err := json.Marshal(persistedNode{ID: node.ID, Labels: CloneStrings(node.Labels), Properties: properties})
		if err != nil {
			return err
		}
		if _, err := output.Write(data); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(output, `],"edges":[`); err != nil {
		return err
	}
	firstEdge := true
	for edgeID, edge := range graph.Edges.Ordered() {
		if !firstEdge {
			if _, err := io.WriteString(output, ","); err != nil {
				return err
			}
		}
		firstEdge = false
		if err := ValidateEdgeType(edge.Type); err != nil {
			return fmt.Errorf("edge %d type: %w", edgeID, err)
		}
		properties, err := encodePropertyStorage(edge.Properties)
		if err != nil {
			return err
		}
		data, err := json.Marshal(persistedEdge{ID: edge.ID, SourceID: edge.SourceID, TargetID: edge.TargetID, Type: edge.Type, Properties: properties})
		if err != nil {
			return err
		}
		if _, err := output.Write(data); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(output, `],"fts":[`); err != nil {
		return err
	}
	first := true
	for nodeID := range graph.Nodes.Ordered() {
		record := graph.FTS.Get(nodeID)
		if record == nil {
			continue
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return fmt.Errorf("FTS record for node %d: %w", nodeID, err)
		}
		if !first {
			if _, err := io.WriteString(output, ","); err != nil {
				return err
			}
		}
		first = false
		data, err := json.Marshal(persistedFTS{NodeID: nodeID, Text: record.Text})
		if err != nil {
			return err
		}
		if _, err := output.Write(data); err != nil {
			return err
		}
	}
	nodeIndexes, err := json.Marshal(persistedPropertyIndexes(graph.NodeProperties))
	if err != nil {
		return err
	}
	edgeIndexes, err := json.Marshal(persistedPropertyIndexes(graph.EdgeProperties))
	if err != nil {
		return err
	}
	streams, err := buildPersistedStreams(graph.Streams)
	if err != nil {
		return err
	}
	streamData, err := json.Marshal(streams)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(output, `],"node_property_indexes":`); err != nil {
		return err
	}
	if _, err := output.Write(nodeIndexes); err != nil {
		return err
	}
	if _, err := io.WriteString(output, `,"edge_property_indexes":`); err != nil {
		return err
	}
	if _, err := output.Write(edgeIndexes); err != nil {
		return err
	}
	if _, err := io.WriteString(output, `,"streams":`); err != nil {
		return err
	}
	if _, err := output.Write(streamData); err != nil {
		return err
	}
	_, err = io.WriteString(output, "}")
	return err
}

func AppendWALCommit(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return AppendWALCommitFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID)
}

func AppendWALCommitFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	snapshot, err := buildPersistedState(graph, nextNodeID, nextEdgeID, commitID)
	if err != nil {
		return err
	}
	value := walPayload{Kind: "snapshot", Snapshot: &snapshot}
	payload, err := encodeBinaryWALPayload(value)
	if err != nil {
		return fmt.Errorf("encode wal entry: %w", err)
	}
	return appendWALRecord(files, snapshot.DatabaseID, snapshot.CommitID, payload, walPayloadRequiresFeatureMarker(value))
}

func RewriteWALSnapshot(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	return RewriteWALSnapshotFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID)
}

func RewriteWALSnapshotFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) error {
	if err := ensureDatabaseID(graph); err != nil {
		return err
	}
	payload, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "wal-payload"))
	if err != nil {
		return err
	}
	payloadPath := payload.Name()
	defer os.Remove(payloadPath)
	defer payload.Close()
	checksum := crc32.NewIEEE()
	output := io.MultiWriter(payload, checksum)
	if _, err := output.Write([]byte{binaryWALSnapshot}); err != nil {
		return err
	}
	if err := writePersistedStateBinary(output, graph, nextNodeID, nextEdgeID, commitID); err != nil {
		return err
	}
	info, err := payload.Stat()
	if err != nil {
		return err
	}
	if info.Size() > maxWALPayloadBytes {
		return errors.New("WAL frame exceeds size limit")
	}
	version := uint16(walVersion)
	if GraphConstraintsPresent(graph) {
		version = constrainedWALVersion
	}
	header, err := encodeWALHeaderFieldsVersion(graph.DatabaseID, commitID, uint64(info.Size()), checksum.Sum32(), version)
	if err != nil {
		return err
	}
	if _, err := payload.Seek(0, io.SeekStart); err != nil {
		return err
	}
	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "wal"))
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if _, err := temp.Write(header[:]); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := io.Copy(temp, payload); err != nil {
		_ = temp.Close()
		return err
	}
	if err := syncAndClose(temp); err != nil {
		return err
	}
	if err := os.Rename(tempPath, files.WAL); err != nil {
		return err
	}
	return syncDirectory(files.Directory)
}

func AppendWALDelta(dbPath string, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, changes GraphDelta) error {
	return AppendWALDeltaFiles(DirectoryDatabaseFiles(dbPath), graph, nextNodeID, nextEdgeID, commitID, changes)
}

func AppendWALDeltaFiles(files DatabaseFiles, graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, changes GraphDelta) error {
	// A delta cannot replace an older-format base: migrate using the complete
	// caller snapshot before writing any current-format history.
	if file, err := os.Open(files.WAL); err == nil {
		var header [walHeaderSize]byte
		_, readErr := io.ReadFull(file, header[:])
		closeErr := file.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if !validSupportedWALHeader(header[:]) {
			return AppendWALCommitFiles(files, graph, nextNodeID, nextEdgeID, commitID)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	delta, err := buildPersistedDelta(graph, nextNodeID, nextEdgeID, commitID, changes)
	if err != nil {
		return err
	}
	kind := "delta"
	if hasPropertyDelta(delta) {
		kind = "property_delta"
	}
	value := walPayload{Kind: kind, Delta: &delta}
	payload, err := encodeBinaryWALPayload(value)
	if err != nil {
		return fmt.Errorf("encode WAL delta: %w", err)
	}
	return appendWALRecord(files, delta.DatabaseID, delta.CommitID, payload, walPayloadRequiresFeatureMarker(value))
}

func appendWALRecord(files DatabaseFiles, databaseID string, commitID uint64, payload []byte, graphConstraints bool) error {
	if err := os.MkdirAll(files.Directory, 0o700); err != nil {
		return fmt.Errorf("create db directory: %w", err)
	}
	version := uint16(walVersion)
	if graphConstraints {
		version = constrainedWALVersion
	}
	header, err := encodeWALHeaderVersion(databaseID, commitID, payload, version)
	if err != nil {
		return err
	}

	walPath := files.WAL
	_, statErr := os.Stat(walPath)
	created := errors.Is(statErr, os.ErrNotExist)
	file, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open wal: %w", err)
	}
	offset, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("seek wal: %w", err)
	}
	if offset > 0 {
		var existingHeader [walHeaderSize]byte
		if _, err := file.ReadAt(existingHeader[:], 0); err != nil {
			_ = file.Close()
			return fmt.Errorf("read wal header: %w", err)
		}
		if !validSupportedWALHeader(existingHeader[:]) {
			_ = file.Close()
			if !validWALHeader(existingHeader[:]) && !bytes.HasPrefix(bytes.TrimSpace(existingHeader[:]), []byte("{")) {
				return fmt.Errorf("%w: existing WAL header", errUnsupportedStorageFormat)
			}
			if len(payload) == 0 || payload[0] != binaryWALSnapshot {
				return errors.New("WAL migration requires a complete snapshot")
			}
			record := append(header[:], payload...)
			return rewriteWAL(files, record)
		}
	}
	if _, err := file.Write(header[:]); err != nil {
		cleanupErr := truncateAndSync(file, offset)
		_ = file.Close()
		return errors.Join(fmt.Errorf("write wal header: %w", err), cleanupErr)
	}
	if _, err := file.Write(payload); err != nil {
		cleanupErr := truncateAndSync(file, offset)
		_ = file.Close()
		return errors.Join(fmt.Errorf("write wal: %w", err), cleanupErr)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("%w: sync wal: %w", ErrCommitOutcomeUnknown, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("%w: close wal: %w", ErrCommitOutcomeUnknown, err)
	}
	if created {
		if err := syncDirectory(files.Directory); err != nil {
			return fmt.Errorf("%w: %w", ErrCommitOutcomeUnknown, err)
		}
	}
	return nil
}

func ResetWAL(dbPath string) error {
	return ResetWALFiles(DirectoryDatabaseFiles(dbPath))
}

func ResetWALFiles(files DatabaseFiles) error {
	file, err := os.OpenFile(files.WAL, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("truncate wal: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync truncated wal: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close truncated wal: %w", err)
	}
	return syncDirectory(files.Directory)
}

func LoadIDReservation(dbPath string, databaseID string) (uint64, uint64, error) {
	return LoadIDReservationFiles(DirectoryDatabaseFiles(dbPath), databaseID)
}

func LoadIDReservationFiles(files DatabaseFiles, databaseID string) (uint64, uint64, error) {
	if err := rejectOversizedFile(files.IDs, maxIDsFileBytes); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, 0, fmt.Errorf("read id reservation: %w", err)
	}
	data, err := os.ReadFile(files.IDs)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("read id reservation: %w", err)
	}
	var ids persistedIDs
	if err := json.Unmarshal(data, &ids); err != nil {
		return 0, 0, fmt.Errorf("decode id reservation: %w", err)
	}
	if ids.Magic != "" {
		if ids.Magic != idsMagic || ids.Version != storageVersion {
			return 0, 0, fmt.Errorf("unsupported ID reservation format %q version %d", ids.Magic, ids.Version)
		}
		if ids.DatabaseID != databaseID {
			return 0, 0, errors.New("ID reservation database ID mismatch")
		}
		if ids.Checksum != checksumIDs(ids.DatabaseID, ids.NextNodeID, ids.NextEdgeID) {
			return 0, 0, errors.New("ID reservation checksum mismatch")
		}
	}
	if ids.NextNodeID > EntityIDExhausted || ids.NextEdgeID > EntityIDExhausted {
		return 0, 0, errors.New("ID reservation high-water mark exceeds entity domain")
	}
	return ids.NextNodeID, ids.NextEdgeID, nil
}

func ReserveIDs(dbPath string, databaseID string, nextNodeID uint64, nextEdgeID uint64) error {
	return ReserveIDsFiles(DirectoryDatabaseFiles(dbPath), databaseID, nextNodeID, nextEdgeID)
}

func ReserveIDsFiles(files DatabaseFiles, databaseID string, nextNodeID uint64, nextEdgeID uint64) error {
	return ReserveIDsFilesWithFault(files, databaseID, nextNodeID, nextEdgeID, nil)
}

// ReserveIDsFilesWithFault persists the allocator high-water marks with the
// same deterministic before/after fault seam used by checkpoint files.
func ReserveIDsFilesWithFault(files DatabaseFiles, databaseID string, nextNodeID uint64, nextEdgeID uint64, fault CheckpointFault) error {
	if nextNodeID > EntityIDExhausted || nextEdgeID > EntityIDExhausted {
		return errors.New("ID reservation high-water mark exceeds entity domain")
	}
	ids := persistedIDs{Magic: idsMagic, Version: storageVersion, DatabaseID: databaseID, NextNodeID: nextNodeID, NextEdgeID: nextEdgeID}
	ids.Checksum = checksumIDs(databaseID, nextNodeID, nextEdgeID)
	data, err := json.Marshal(ids)
	if err != nil {
		return fmt.Errorf("encode id reservation: %w", err)
	}
	if err := runCheckpointFault(fault, "ids-create", false); err != nil {
		return err
	}
	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "ids"))
	if err != nil {
		return fmt.Errorf("create temp id reservation: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if fault != nil {
		defer temp.Close()
	}
	if fault == nil {
		if err := writeFileDurably(temp, data); err != nil {
			return fmt.Errorf("write id reservation: %w", err)
		}
	} else {
		if err := runCheckpointFault(fault, "ids-create", true); err != nil {
			return err
		}
		if err := runCheckpointFault(fault, "ids-write", false); err != nil {
			return err
		}
		count, err := temp.Write(data)
		if err == nil && count != len(data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return fmt.Errorf("write id reservation: %w", err)
		}
		if err := runCheckpointFault(fault, "ids-write", true); err != nil {
			return err
		}
		if err := runCheckpointFault(fault, "ids-sync", false); err != nil {
			return err
		}
		if err := temp.Sync(); err != nil {
			return fmt.Errorf("sync id reservation: %w", err)
		}
		if err := runCheckpointFault(fault, "ids-sync", true); err != nil {
			return err
		}
		if err := runCheckpointFault(fault, "ids-close", false); err != nil {
			return err
		}
		if err := temp.Close(); err != nil {
			return fmt.Errorf("close id reservation: %w", err)
		}
		if err := runCheckpointFault(fault, "ids-close", true); err != nil {
			return err
		}
	}
	if fault != nil {
		if err := runCheckpointFault(fault, "ids-rename", false); err != nil {
			return err
		}
	}
	if err := os.Rename(tempPath, files.IDs); err != nil {
		return fmt.Errorf("rename id reservation: %w", err)
	}
	if fault == nil {
		return syncDirectory(files.Directory)
	}
	if err := runCheckpointFault(fault, "ids-rename", true); err != nil {
		return err
	}
	if err := runCheckpointFault(fault, "ids-dir-sync", false); err != nil {
		return err
	}
	if err := syncDirectory(files.Directory); err != nil {
		return err
	}
	return runCheckpointFault(fault, "ids-dir-sync", true)
}

func checksumIDs(databaseID string, nextNodeID uint64, nextEdgeID uint64) uint32 {
	data := make([]byte, len(databaseID)+16)
	copy(data, databaseID)
	binary.BigEndian.PutUint64(data[len(databaseID):], nextNodeID)
	binary.BigEndian.PutUint64(data[len(databaseID)+8:], nextEdgeID)
	return crc32.ChecksumIEEE(data)
}

func writeFileDurably(file *os.File, data []byte) error {
	count, err := file.Write(data)
	if err == nil && count != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func syncAndClose(file *os.File) error {
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func truncateAndSync(file *os.File, offset int64) error {
	if err := file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate failed wal record: %w", err)
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek truncated wal: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync truncated wal: %w", err)
	}
	return nil
}

func syncDirectory(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directory, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open database directory: %w", err)
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return fmt.Errorf("sync database directory: %w", err)
	}
	if err := directory.Close(); err != nil {
		return fmt.Errorf("close database directory: %w", err)
	}
	return nil
}

func SimulateCrash(dbPath string) error {
	files := DirectoryDatabaseFiles(dbPath)
	// Page commits have no disposable checkpoint: the page file is authoritative.
	// Actual crash recovery is exercised with a subprocess exiting without Close.
	for _, path := range []string{files.State, files.State + ".pages"} {
		page, err := pagestore.IsFile(path)
		if err != nil {
			return err
		}
		if page {
			return nil
		}
	}
	if err := os.Remove(files.State); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove state checkpoint: %w", err)
	}
	if err := os.Remove(filepath.Join(dbPath, ".state.tmp")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove temp checkpoint: %w", err)
	}
	return nil
}

func loadCheckpointSnapshot(dbPath string) (*persistedState, error) {
	return loadCheckpointSnapshotFilesContext(context.Background(), DirectoryDatabaseFiles(dbPath), maxStateFileBytes)
}

func loadCheckpointSnapshotContext(ctx context.Context, dbPath string, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadCheckpointSnapshotFilesContext(ctx, DirectoryDatabaseFiles(dbPath), maxCanonicalBytes)
}

func loadCheckpointSnapshotFilesContext(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadCheckpointSnapshotFilesContextWithRecoveryBudget(ctx, files, maxCanonicalBytes, &recoveryBudget{})
}

func loadCheckpointSnapshotFilesContextWithRecoveryBudget(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, budget *recoveryBudget) (*persistedState, error) {
	path := files.State
	fileLimit := min(uint64(maxStateFileBytes), multiplySaturated(maxCanonicalBytes, 2))
	if fileLimit <= maxStateFileBytes-stateHeaderSize {
		fileLimit += stateHeaderSize
	}
	if err := rejectOversizedFile(path, int64(fileLimit)); err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var magic [8]byte
	if _, err := io.ReadFull(file, magic[:]); err != nil {
		return nil, err
	}
	if magic == stateBinaryMagic || magic == jsonStateBinaryMagic || magic == legacyStateBinaryMagic {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return loadBinaryCheckpointContextWithRecoveryBudget(ctx, file, maxCanonicalBytes, budget)
	}
	if strings.HasPrefix(string(magic[:]), "LDBSTAT") {
		return nil, fmt.Errorf("%w: state magic %q", errUnsupportedStorageFormat, magic)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if err := budget.decodedBytes(uint64(info.Size())); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(&contextReader{ctx: ctx, reader: io.LimitReader(file, int64(fileLimit)+1)})
	if err != nil {
		return nil, err
	}

	var envelope persistedEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("decode state: %w", err)
	}
	if envelope.Magic == "" {
		var snapshot persistedState
		if err := json.Unmarshal(data, &snapshot); err != nil {
			return nil, fmt.Errorf("decode legacy state: %w", err)
		}
		return &snapshot, nil
	}
	if envelope.Magic != stateMagic || envelope.Version != storageVersion {
		return nil, fmt.Errorf("unsupported state format %q version %d", envelope.Magic, envelope.Version)
	}
	if crc32.ChecksumIEEE(envelope.Payload) != envelope.Checksum {
		return nil, errors.New("state checksum mismatch")
	}
	var snapshot persistedState
	if err := json.Unmarshal(envelope.Payload, &snapshot); err != nil {
		return nil, fmt.Errorf("decode state payload: %w", err)
	}
	if snapshot.DatabaseID != envelope.DatabaseID || snapshot.CommitID != envelope.CommitID {
		return nil, errors.New("state envelope metadata mismatch")
	}
	return &snapshot, nil
}

func loadBinaryCheckpoint(file *os.File) (*persistedState, error) {
	return loadBinaryCheckpointContext(context.Background(), file, maxStateFileBytes)
}

func loadBinaryCheckpointContext(ctx context.Context, file *os.File, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadBinaryCheckpointContextWithRecoveryBudget(ctx, file, maxCanonicalBytes, &recoveryBudget{})
}

func loadBinaryCheckpointContextWithRecoveryBudget(ctx context.Context, file *os.File, maxCanonicalBytes uint64, budget *recoveryBudget) (*persistedState, error) {
	var header [stateHeaderSize]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return nil, err
	}
	version := binary.BigEndian.Uint16(header[8:10])
	if version > constrainedStateVersion {
		return nil, fmt.Errorf("%w: state version %d", errUnsupportedStorageFormat, binary.BigEndian.Uint16(header[8:10]))
	}
	if !validStateHeader(header[:]) {
		return nil, errors.New("invalid state header")
	}
	payloadLength := binary.BigEndian.Uint64(header[20:28])
	if payloadLength > maxStateFileBytes-stateHeaderSize || payloadLength > maxCanonicalBytes || payloadLength > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("%w: state payload exceeds size limit", ErrLoadResourceLimit)
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if payloadLength != uint64(info.Size()-stateHeaderSize) {
		return nil, errors.New("state payload length mismatch")
	}
	if err := budget.decodedBytes(payloadLength); err != nil {
		return nil, err
	}

	checksum := crc32.NewIEEE()
	input := io.TeeReader(&contextReader{ctx: ctx, reader: io.LimitReader(file, int64(payloadLength))}, checksum)
	var snapshot persistedState
	if version == stateVersion || version == constrainedStateVersion {
		decoded, err := decodeBinaryStatePayload(bufio.NewReaderSize(input, 64<<10), payloadLength, maxCanonicalBytes)
		if err != nil {
			// Buffered bytes have already reached the checksum through input.
			if _, drainErr := io.Copy(io.Discard, input); drainErr != nil {
				return nil, drainErr
			}
			if checksum.Sum32() != binary.BigEndian.Uint32(header[28:32]) {
				return nil, errors.New("state checksum mismatch")
			}
			return nil, fmt.Errorf("decode binary state payload: %w", err)
		}
		snapshot = *decoded
	} else {
		decoder := json.NewDecoder(input)
		if err := decoder.Decode(&snapshot); err != nil {
			return nil, fmt.Errorf("decode state payload: %w", err)
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			return nil, errors.New("state payload has trailing data")
		}
	}
	if err := validatePersistedGraphConstraintsVersion(snapshot.AppMetadata, version == constrainedStateVersion); err != nil {
		return nil, err
	}
	if checksum.Sum32() != binary.BigEndian.Uint32(header[28:32]) {
		return nil, errors.New("state checksum mismatch")
	}
	databaseID := string(header[32:64])
	commitID := binary.BigEndian.Uint64(header[12:20])
	if snapshot.DatabaseID != databaseID || snapshot.CommitID != commitID {
		return nil, errors.New("state header metadata mismatch")
	}
	return &snapshot, nil
}

func encodeStateHeader(databaseID string, commitID uint64, payloadLength uint64, checksum uint32) ([stateHeaderSize]byte, error) {
	return encodeStateHeaderVersion(databaseID, commitID, payloadLength, checksum, stateVersion)
}

func encodeStateHeaderForGraph(graph *GraphState, commitID uint64, payloadLength uint64, checksum uint32) ([stateHeaderSize]byte, error) {
	return encodeStateHeaderVersion(graph.DatabaseID, commitID, payloadLength, checksum, stateVersionForGraphConstraints(GraphConstraintsPresent(graph)))
}

func stateVersionForGraphConstraints(constrained bool) uint16 {
	if constrained {
		return constrainedStateVersion
	}
	return stateVersion
}

func encodeStateHeaderVersion(databaseID string, commitID uint64, payloadLength uint64, checksum uint32, version uint16) ([stateHeaderSize]byte, error) {
	if err := validateDatabaseID(databaseID); err != nil {
		return [stateHeaderSize]byte{}, err
	}
	if payloadLength > uint64(math.MaxInt64)-stateHeaderSize {
		return [stateHeaderSize]byte{}, errors.New("state payload exceeds size limit")
	}
	var header [stateHeaderSize]byte
	copy(header[:8], stateBinaryMagic[:])
	binary.BigEndian.PutUint16(header[8:10], version)
	binary.BigEndian.PutUint16(header[10:12], stateHeaderSize)
	binary.BigEndian.PutUint64(header[12:20], commitID)
	binary.BigEndian.PutUint64(header[20:28], payloadLength)
	binary.BigEndian.PutUint32(header[28:32], checksum)
	copy(header[32:], databaseID)
	return header, nil
}

func validStateHeader(header []byte) bool {
	if len(header) < stateHeaderSize || binary.BigEndian.Uint16(header[10:12]) != stateHeaderSize {
		return false
	}
	magic := string(header[:8])
	version := binary.BigEndian.Uint16(header[8:10])
	return magic == string(stateBinaryMagic[:]) && (version == stateVersion || version == constrainedStateVersion) || magic == string(jsonStateBinaryMagic[:]) && version == jsonStateVersion || magic == string(legacyStateBinaryMagic[:]) && version == legacyStateVersion
}

func loadLatestWALSnapshot(dbPath string) (*persistedState, error) {
	return loadLatestWALSnapshotFilesContext(context.Background(), DirectoryDatabaseFiles(dbPath), maxWALFrameBytes)
}

func loadLatestWALSnapshotContext(ctx context.Context, dbPath string, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadLatestWALSnapshotFilesContext(ctx, DirectoryDatabaseFiles(dbPath), maxCanonicalBytes)
}

func loadLatestWALSnapshotContextWithBase(ctx context.Context, dbPath string, maxCanonicalBytes uint64, base *persistedState) (*persistedState, error) {
	return loadLatestWALSnapshotFilesContextWithBase(ctx, DirectoryDatabaseFiles(dbPath), maxCanonicalBytes, base)
}

func loadLatestWALSnapshotFilesContext(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadLatestWALSnapshotFilesContextWithBase(ctx, files, maxCanonicalBytes, nil)
}

func loadLatestWALSnapshotFilesContextWithBase(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, base *persistedState) (*persistedState, error) {
	return loadLatestWALSnapshotFilesContextWithBaseAndRecoveryBudget(ctx, files, maxCanonicalBytes, base, &recoveryBudget{})
}

func loadLatestWALSnapshotFilesContextWithBaseAndRecoveryBudget(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, base *persistedState, budget *recoveryBudget) (*persistedState, error) {
	state, _, err := loadLatestWALSnapshotFilesContextWithBaseAndRecoveryBudgetAndAppendReady(ctx, files, maxCanonicalBytes, base, budget)
	return state, err
}

func loadLatestWALSnapshotFilesContextWithBaseAndRecoveryBudgetAndAppendReady(ctx context.Context, files DatabaseFiles, maxCanonicalBytes uint64, base *persistedState, budget *recoveryBudget) (*persistedState, bool, error) {
	file, err := os.Open(files.WAL)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()

	var magic [8]byte
	if _, err := io.ReadFull(file, magic[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, false, os.ErrNotExist
		}
		return nil, false, fmt.Errorf("read wal magic: %w", err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, false, fmt.Errorf("rewind wal: %w", err)
	}
	if magic == walMagic || magic == binaryWALMagic || magic == jsonWALMagic || magic == legacyWALMagic {
		state, ready, err := loadLatestWALV2ContextWithRecoveryBudgetAndAppendReady(ctx, file, maxCanonicalBytes, base, budget)
		return state, ready && magic == walMagic, err
	}
	if strings.HasPrefix(string(magic[:]), "LDBWAL") {
		return nil, false, fmt.Errorf("%w: WAL magic %q", errUnsupportedStorageFormat, magic)
	}
	state, err := loadLatestLegacyWALContextWithRecoveryBudget(ctx, file, maxCanonicalBytes, budget)
	return state, false, err
}

func WALReadyForAppend(dbPath string) bool {
	return WALFilesReadyForAppend(DirectoryDatabaseFiles(dbPath))
}

func WALFilesReadyForAppend(files DatabaseFiles) bool {
	file, err := os.Open(files.WAL)
	if err != nil {
		return false
	}
	defer file.Close()
	var header [walHeaderSize]byte
	if _, err := io.ReadFull(file, header[:]); err != nil || !validSupportedWALHeader(header[:]) {
		return false
	}
	payloadLength := binary.BigEndian.Uint64(header[20:28])
	if payloadLength > maxWALFrameBytes || payloadLength > uint64(^uint(0)>>1) {
		return false
	}
	payload := make([]byte, int(payloadLength))
	if _, err := io.ReadFull(file, payload); err != nil || crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(header[28:32]) {
		return false
	}
	if !walFramesComplete(file) {
		return false
	}
	var wrapper walPayload
	if decodeWALPayloadBytes(context.Background(), header[:], payload, maxWALFrameBytes, &wrapper) == nil && wrapper.Kind == "checkpoint" {
		return true
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false
	}
	_, err = loadLatestWALV2(file)
	return err == nil
}

func walFramesComplete(file *os.File) bool {
	info, err := file.Stat()
	if err != nil {
		return false
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false
	}
	defer func() { _, _ = file.Seek(0, io.SeekStart) }()
	for offset := int64(0); offset < info.Size(); {
		if info.Size()-offset < walHeaderSize {
			return false
		}
		var header [walHeaderSize]byte
		if _, err := io.ReadFull(file, header[:]); err != nil || !validSupportedWALHeader(header[:]) {
			return false
		}
		payloadLength := binary.BigEndian.Uint64(header[20:28])
		if payloadLength > maxWALFrameBytes || payloadLength > uint64(info.Size()-offset-walHeaderSize) {
			return false
		}
		if _, err := file.Seek(int64(payloadLength), io.SeekCurrent); err != nil {
			return false
		}
		offset += walHeaderSize + int64(payloadLength)
	}
	return true
}

func loadLatestLegacyWALContextWithRecoveryBudget(ctx context.Context, file *os.File, maxCanonicalBytes uint64, budget *recoveryBudget) (*persistedState, error) {
	reader := bufio.NewReader(&contextReader{ctx: ctx, reader: file})
	var latest *persistedState
	for {
		line, err := readLegacyWALLine(reader, min(maxCanonicalBytes, budget.remainingDecodedBytes()))
		if err == ErrLoadResourceLimit {
			return nil, err
		}
		if len(line) > 0 && err == nil {
			if err := budget.frame(); err != nil {
				return nil, err
			}
			if err := budget.decodedBytes(uint64(len(line))); err != nil {
				return nil, err
			}
			var entry persistedState
			if decodeErr := json.Unmarshal(trimTrailingNewline(line), &entry); decodeErr != nil {
				return nil, fmt.Errorf("decode wal: %w", decodeErr)
			}
			if latest != nil && (latest.CommitID == ^uint64(0) || entry.CommitID != latest.CommitID+1) {
				return nil, fmt.Errorf("wal commit id %d does not follow %d", entry.CommitID, latest.CommitID)
			}
			entryCopy := entry
			if err := budget.replayWork(persistedStateWork(entry)); err != nil {
				return nil, err
			}
			latest = &entryCopy
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read wal: %w", err)
		}
	}
	if latest == nil {
		return nil, os.ErrNotExist
	}
	return latest, nil
}

func readLegacyWALLine(reader *bufio.Reader, limit uint64) ([]byte, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if uint64(len(fragment)) > limit-uint64(len(line)) {
			return nil, ErrLoadResourceLimit
		}
		line = append(line, fragment...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

func loadLatestWALV2(file *os.File) (*persistedState, error) {
	return loadLatestWALV2Context(context.Background(), file, maxWALFrameBytes)
}

func loadLatestWALV2Context(ctx context.Context, file *os.File, maxCanonicalBytes uint64) (*persistedState, error) {
	return loadLatestWALV2ContextWithBase(ctx, file, maxCanonicalBytes, nil)
}

func loadLatestWALV2ContextWithBase(ctx context.Context, file *os.File, maxCanonicalBytes uint64, base *persistedState) (*persistedState, error) {
	return loadLatestWALV2ContextWithRecoveryBudget(ctx, file, maxCanonicalBytes, base, &recoveryBudget{})
}

func loadLatestWALV2ContextWithRecoveryBudget(ctx context.Context, file *os.File, maxCanonicalBytes uint64, base *persistedState, budget *recoveryBudget) (*persistedState, error) {
	state, _, err := loadLatestWALV2ContextWithRecoveryBudgetAndAppendReady(ctx, file, maxCanonicalBytes, base, budget)
	return state, err
}

func loadLatestWALV2ContextWithRecoveryBudgetAndAppendReady(ctx context.Context, file *os.File, maxCanonicalBytes uint64, base *persistedState, budget *recoveryBudget) (*persistedState, bool, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("stat WAL: %w", err)
	}
	var accumulator *walAccumulator
	currentFormat := true
	var headerBuffer [walHeaderSize]byte
	var wrapper walPayload
	payloadReader := bufio.NewReaderSize(nil, 4096)
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		header, err := readWALHeader(file, &headerBuffer)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				if accumulator == nil {
					return nil, false, os.ErrNotExist
				}
				state, stateErr := accumulator.persistedState()
				if stateErr != nil {
					return nil, false, fmt.Errorf("serialize WAL state: %w", stateErr)
				}
				return &state, false, nil
			}
			return nil, false, fmt.Errorf("read wal header: %w", err)
		}
		if !validWALHeader(header) {
			return nil, false, errors.New("invalid WAL frame header")
		}
		if !validSupportedWALHeader(header) {
			currentFormat = false
		}
		payloadLength := binary.BigEndian.Uint64(header[20:28])
		if payloadLength > maxWALFrameBytes || payloadLength > maxCanonicalBytes || payloadLength > uint64(^uint(0)>>1) {
			return nil, false, fmt.Errorf("%w: WAL frame exceeds size limit", ErrLoadResourceLimit)
		}
		offset, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, false, fmt.Errorf("locate WAL payload: %w", err)
		}
		if payloadLength > uint64(max(int64(0), info.Size()-offset)) {
			if accumulator == nil {
				return nil, false, os.ErrNotExist
			}
			state, stateErr := accumulator.persistedState()
			if stateErr != nil {
				return nil, false, fmt.Errorf("serialize WAL state: %w", stateErr)
			}
			return &state, false, nil
		}
		if err := budget.frame(); err != nil {
			return nil, false, err
		}
		if err := budget.decodedBytes(payloadLength); err != nil {
			return nil, false, err
		}

		wrapper = walPayload{}
		var payload []byte
		if isBinaryWALHeader(header) {
			limited := &io.LimitedReader{R: &contextReader{ctx: ctx, reader: file}, N: int64(payloadLength)}
			checksum := crc32.NewIEEE()
			payloadReader.Reset(io.TeeReader(limited, checksum))
			wrapper, err = decodeBinaryWALPayloadForHeader(header, payloadReader, payloadLength, maxCanonicalBytes)
			if err != nil {
				// A decoder EOF can mean an invalid logical length, not a torn file.
				// Hash only unread underlying bytes; buffered bytes are already hashed.
				if _, drainErr := io.Copy(io.Discard, io.TeeReader(limited, checksum)); drainErr != nil {
					return nil, false, drainErr
				}
				if limited.N > 0 {
					if accumulator == nil {
						return nil, false, os.ErrNotExist
					}
					state, stateErr := accumulator.persistedState()
					if stateErr != nil {
						return nil, false, stateErr
					}
					return &state, false, nil
				}
				if checksum.Sum32() != binary.BigEndian.Uint32(header[28:32]) {
					return nil, false, errors.New("WAL checksum mismatch")
				}
				return nil, false, fmt.Errorf("decode binary WAL payload: %w", err)
			}
			if checksum.Sum32() != binary.BigEndian.Uint32(header[28:32]) {
				return nil, false, errors.New("WAL checksum mismatch")
			}
		} else {
			payload = make([]byte, int(payloadLength))
			if _, err := io.ReadFull(&contextReader{ctx: ctx, reader: file}, payload); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					if accumulator == nil {
						return nil, false, os.ErrNotExist
					}
					state, stateErr := accumulator.persistedState()
					if stateErr != nil {
						return nil, false, fmt.Errorf("serialize WAL state: %w", stateErr)
					}
					return &state, false, nil
				}
				return nil, false, fmt.Errorf("read wal payload: %w", err)
			}
			if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(header[28:32]) {
				return nil, false, errors.New("WAL checksum mismatch")
			}
			// The accumulator copies snapshot and delta data it retains. Reuse the
			// wrapper allocation, but clear pointers before decoding each frame so
			// omitted JSON fields cannot carry over from the previous frame.
			wrapper = walPayload{}
			if err := unmarshalContext(ctx, payload, &wrapper); err != nil {
				return nil, false, fmt.Errorf("decode WAL payload: %w", err)
			}
		}
		if wrapper.Kind == "" {
			var snapshot persistedState
			if err := unmarshalContext(ctx, payload, &snapshot); err != nil {
				return nil, false, fmt.Errorf("decode legacy v2 WAL payload: %w", err)
			}
			wrapper = walPayload{Kind: "snapshot", Snapshot: &snapshot}
		}
		commitID := binary.BigEndian.Uint64(header[12:20])
		databaseID := string(header[walDatabaseIDAt:legacyWALHeaderSize])
		switch wrapper.Kind {
		case "snapshot":
			if wrapper.Snapshot == nil || wrapper.Snapshot.CommitID != commitID || wrapper.Snapshot.DatabaseID != databaseID {
				return nil, false, errors.New("WAL snapshot metadata mismatch")
			}
			if accumulator != nil && (databaseID != accumulator.state.DatabaseID || accumulator.state.CommitID == ^uint64(0) || commitID != accumulator.state.CommitID+1) {
				return nil, false, errors.New("WAL snapshot history regression")
			}
			var err error
			if err := budget.replayWork(persistedStateWork(*wrapper.Snapshot)); err != nil {
				return nil, false, err
			}
			accumulator, err = newWALAccumulator(ctx, *wrapper.Snapshot)
			if err != nil {
				return nil, false, fmt.Errorf("invalid WAL snapshot: %w", err)
			}
		case "delta":
			if wrapper.Delta == nil || wrapper.Delta.CommitID != commitID || wrapper.Delta.DatabaseID != databaseID {
				return nil, false, errors.New("WAL delta metadata mismatch")
			}
			if hasPropertyDelta(*wrapper.Delta) {
				return nil, false, errors.New("WAL delta contains property changes")
			}
			if accumulator == nil {
				return nil, false, errors.New("WAL delta has no base snapshot")
			}
			if databaseID != accumulator.state.DatabaseID || accumulator.state.CommitID == ^uint64(0) || commitID != accumulator.state.CommitID+1 {
				return nil, false, errors.New("WAL delta history regression")
			}
			if err := budget.replayWork(persistedDeltaWork(*wrapper.Delta)); err != nil {
				return nil, false, err
			}
			if err := accumulator.apply(*wrapper.Delta); err != nil {
				return nil, false, fmt.Errorf("invalid WAL delta: %w", err)
			}
		case "property_delta":
			if wrapper.Delta == nil || wrapper.Delta.CommitID != commitID || wrapper.Delta.DatabaseID != databaseID {
				return nil, false, errors.New("WAL property delta metadata mismatch")
			}
			if !hasPropertyDelta(*wrapper.Delta) {
				return nil, false, errEmptyPropertyDelta
			}
			if accumulator == nil {
				return nil, false, errors.New("WAL property delta has no base snapshot")
			}
			if databaseID != accumulator.state.DatabaseID || accumulator.state.CommitID == ^uint64(0) || commitID != accumulator.state.CommitID+1 {
				return nil, false, errors.New("WAL property delta history regression")
			}
			work, err := propertyDeltaWork(ctx, accumulator, *wrapper.Delta)
			if err != nil {
				return nil, false, err
			}
			if err := budget.replayWork(work); err != nil {
				return nil, false, err
			}
			prepared, err := preparePropertyDelta(ctx, accumulator, *wrapper.Delta)
			if err != nil {
				return nil, false, fmt.Errorf("invalid WAL property delta: %w", err)
			}
			propertyDelta := *wrapper.Delta
			propertyDelta.NodePropertyChanges = nil
			propertyDelta.EdgePropertyChanges = nil
			if err := accumulator.apply(propertyDelta); err != nil {
				return nil, false, fmt.Errorf("invalid WAL property delta: %w", err)
			}
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			for _, change := range prepared {
				if change.nodeID != 0 {
					node := accumulator.nodes[change.nodeID]
					node.Properties = change.properties
					accumulator.nodes[change.nodeID] = node
					accumulator.nodePropertyTotals[change.nodeID] = change.totals
				} else {
					edge := accumulator.edges[change.edgeID]
					edge.Properties = change.properties
					accumulator.edges[change.edgeID] = edge
					accumulator.edgePropertyTotals[change.edgeID] = change.totals
				}
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
			}
		case "checkpoint":
			if accumulator != nil {
				return nil, false, errors.New("WAL checkpoint base mismatch")
			}
			if base == nil || base.DatabaseID != databaseID {
				return nil, false, errors.New("WAL checkpoint base mismatch")
			}
			if base.CommitID > commitID {
				return nil, false, os.ErrNotExist
			}
			if base.CommitID != commitID {
				return nil, false, errors.New("WAL checkpoint base mismatch")
			}
			var err error
			if err := budget.replayState(base); err != nil {
				return nil, false, err
			}
			accumulator, err = newWALAccumulator(ctx, *base)
			if err != nil {
				return nil, false, fmt.Errorf("invalid WAL checkpoint base: %w", err)
			}
		default:
			return nil, false, fmt.Errorf("unknown WAL payload kind %q", wrapper.Kind)
		}
	}
	if accumulator == nil {
		return nil, false, os.ErrNotExist
	}
	state, err := accumulator.persistedState()
	if err != nil {
		return nil, false, fmt.Errorf("serialize WAL state: %w", err)
	}
	return &state, currentFormat, nil
}

type walAccumulator struct {
	state              persistedState
	streams            StreamStore
	metadata           map[string]persistedAppMetadata
	nodes              map[uint64]persistedNode
	edges              map[uint64]persistedEdge
	fts                map[uint64]persistedFTS
	incident           map[uint64]uint64
	nodePropertyTotals map[uint64]propertyTotals
	edgePropertyTotals map[uint64]propertyTotals
}

func newWALAccumulator(ctx context.Context, state persistedState) (*walAccumulator, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if state.DatabaseID != "" {
		if err := validateDatabaseID(state.DatabaseID); err != nil {
			return nil, err
		}
	}
	if state.CommitID == ^uint64(0) {
		return nil, errors.New("commit ID space exhausted")
	}
	if state.NextNodeID == 0 {
		state.NextNodeID = 1
	}
	if state.NextEdgeID == 0 {
		state.NextEdgeID = 1
	}
	if err := ValidateIDHighWater(state.NextNodeID); err != nil {
		return nil, err
	}
	if err := ValidateIDHighWater(state.NextEdgeID); err != nil {
		return nil, err
	}
	accumulator := &walAccumulator{
		state:    state,
		metadata: make(map[string]persistedAppMetadata, len(state.AppMetadata)),
		nodes:    make(map[uint64]persistedNode, len(state.Nodes)),
		edges:    make(map[uint64]persistedEdge, len(state.Edges)),
		fts:      make(map[uint64]persistedFTS, len(state.FTS)),
		incident: make(map[uint64]uint64),
	}
	for _, entry := range state.AppMetadata {
		if len(entry.Key) == 0 || len(entry.Key) > maxAppMetadataKeyBytes {
			return nil, errors.New("invalid stored application metadata key length")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := string(entry.Key)
		if _, exists := accumulator.metadata[key]; exists {
			return nil, errors.New("duplicate stored application metadata key")
		}
		accumulator.metadata[string(entry.Key)] = persistedAppMetadata{Key: slices.Clone(entry.Key), Value: slices.Clone(entry.Value)}
	}
	var maxNodeID uint64
	for index, node := range state.Nodes {
		if index&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if err := ValidateEntityID(node.ID); err != nil {
			return nil, fmt.Errorf("stored node %d: %w", node.ID, err)
		}
		if err := ValidateCreateLabels(node.Labels); err != nil {
			return nil, fmt.Errorf("stored node %d labels: %w", node.ID, err)
		}
		if _, exists := accumulator.nodes[node.ID]; exists {
			return nil, fmt.Errorf("duplicate stored node id %d", node.ID)
		}
		if _, err := decodePropertyMap(node.Properties); err != nil {
			return nil, fmt.Errorf("decode node %d properties: %w", node.ID, err)
		}
		accumulator.nodes[node.ID] = node
		maxNodeID = max(maxNodeID, node.ID)
	}
	var maxEdgeID uint64
	for index, edge := range state.Edges {
		if index&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if err := ValidateEntityID(edge.ID); err != nil {
			return nil, fmt.Errorf("stored edge %d: %w", edge.ID, err)
		}
		if err := ValidateEntityID(edge.SourceID); err != nil {
			return nil, fmt.Errorf("stored edge source %d: %w", edge.SourceID, err)
		}
		if err := ValidateEntityID(edge.TargetID); err != nil {
			return nil, fmt.Errorf("stored edge target %d: %w", edge.TargetID, err)
		}
		if err := ValidateEdgeType(edge.Type); err != nil {
			return nil, fmt.Errorf("stored edge %d type: %w", edge.ID, err)
		}
		if _, exists := accumulator.edges[edge.ID]; exists {
			return nil, fmt.Errorf("duplicate stored edge id %d", edge.ID)
		}
		if _, ok := accumulator.nodes[edge.SourceID]; !ok {
			return nil, fmt.Errorf("stored edge %d references missing node", edge.ID)
		}
		if _, ok := accumulator.nodes[edge.TargetID]; !ok {
			return nil, fmt.Errorf("stored edge %d references missing node", edge.ID)
		}
		if _, err := decodePropertyMap(edge.Properties); err != nil {
			return nil, fmt.Errorf("decode edge %d properties: %w", edge.ID, err)
		}
		accumulator.edges[edge.ID] = edge
		accumulator.incident[edge.SourceID]++
		accumulator.incident[edge.TargetID]++
		maxEdgeID = max(maxEdgeID, edge.ID)
	}
	if err := validatePersistedPropertyIndexes(ctx, state.NodeIndexes, "node"); err != nil {
		return nil, err
	}
	if err := validatePersistedPropertyIndexes(ctx, state.EdgeIndexes, "edge"); err != nil {
		return nil, err
	}
	for index, record := range state.FTS {
		if index&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if err := ValidateEntityID(record.NodeID); err != nil {
			return nil, fmt.Errorf("stored FTS node %d: %w", record.NodeID, err)
		}
		if _, ok := accumulator.nodes[record.NodeID]; !ok {
			return nil, fmt.Errorf("stored FTS record references missing node %d", record.NodeID)
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return nil, fmt.Errorf("stored FTS record for node %d: %w", record.NodeID, err)
		}
		if _, exists := accumulator.fts[record.NodeID]; exists {
			return nil, fmt.Errorf("duplicate stored FTS node id %d", record.NodeID)
		}
		accumulator.fts[record.NodeID] = record
	}
	streams, err := decodePersistedStreams(state.Streams)
	if err != nil {
		return nil, fmt.Errorf("decode streams: %w", err)
	}
	accumulator.streams = streams
	if state.NextNodeID <= maxNodeID {
		if maxNodeID == ^uint64(0) {
			return nil, errors.New("node id space exhausted")
		}
		state.NextNodeID = maxNodeID + 1
	}
	if state.NextEdgeID <= maxEdgeID {
		if maxEdgeID == ^uint64(0) {
			return nil, errors.New("edge id space exhausted")
		}
		state.NextEdgeID = maxEdgeID + 1
	}
	accumulator.state.NextNodeID = state.NextNodeID
	accumulator.state.NextEdgeID = state.NextEdgeID
	return accumulator, nil
}

func validatePersistedPropertyIndexes(ctx context.Context, indexes []persistedPropertyIndexDefinition, kind string) error {
	seen := make(map[PropertyIndexDefinition]struct{}, len(indexes))
	for _, stored := range indexes {
		if err := ctx.Err(); err != nil {
			return err
		}
		definition := PropertyIndexDefinition{Scope: stored.Scope, Property: stored.Property}
		if definition.Scope == "" || definition.Property == "" {
			return fmt.Errorf("stored %s property index has an empty definition", kind)
		}
		if _, exists := seen[definition]; exists {
			return fmt.Errorf("duplicate stored %s property index", kind)
		}
		seen[definition] = struct{}{}
	}
	return nil
}

func (accumulator *walAccumulator) apply(delta persistedDelta) error {
	if err := ValidateIDHighWater(delta.NextNodeID); err != nil {
		return err
	}
	if err := ValidateIDHighWater(delta.NextEdgeID); err != nil {
		return err
	}
	if delta.NextNodeID < accumulator.state.NextNodeID || delta.NextEdgeID < accumulator.state.NextEdgeID {
		return errors.New("WAL ID high-water mark regressed")
	}
	if err := validateUniqueDeltaIDs(delta.DeleteNodes, delta.UpsertNodes, func(node persistedNode) uint64 { return node.ID }); err != nil {
		return fmt.Errorf("node operations: %w", err)
	}
	if err := validateUniqueDeltaIDs(delta.DeleteEdges, delta.UpsertEdges, func(edge persistedEdge) uint64 { return edge.ID }); err != nil {
		return fmt.Errorf("edge operations: %w", err)
	}
	for _, edge := range delta.UpsertEdges {
		if err := ValidateEntityID(edge.SourceID); err != nil {
			return fmt.Errorf("edge operations: %w", err)
		}
		if err := ValidateEntityID(edge.TargetID); err != nil {
			return fmt.Errorf("edge operations: %w", err)
		}
	}
	if err := validateUniqueDeltaIDs(delta.DeleteFTS, delta.UpsertFTS, func(record persistedFTS) uint64 { return record.NodeID }); err != nil {
		return fmt.Errorf("FTS operations: %w", err)
	}
	if delta.Streams != nil && len(delta.StreamOperations) != 0 {
		return errors.New("WAL delta mixes full and incremental streams")
	}
	seenMetadata := make(map[string]struct{}, len(delta.AppMetadata))
	for _, change := range delta.AppMetadata {
		if len(change.Key) == 0 || len(change.Key) > maxAppMetadataKeyBytes || change.Delete && len(change.Value) != 0 {
			return errors.New("invalid WAL application metadata change")
		}
		key := string(change.Key)
		if _, exists := seenMetadata[key]; exists {
			return errors.New("duplicate WAL application metadata change")
		}
		seenMetadata[key] = struct{}{}
	}
	var streams StreamStore
	if delta.Streams != nil {
		if _, err := decodePersistedStreams(*delta.Streams); err != nil {
			return fmt.Errorf("decode streams: %w", err)
		}
	} else if len(delta.StreamOperations) != 0 {
		var err error
		streams, err = ApplyPersistedStreamOperations(accumulator.streams, delta.StreamOperations)
		if err != nil {
			return fmt.Errorf("apply stream operations: %w", err)
		}
	}
	for _, change := range delta.AppMetadata {
		key := string(change.Key)
		if change.Delete {
			delete(accumulator.metadata, key)
		} else {
			accumulator.metadata[key] = persistedAppMetadata{Key: slices.Clone(change.Key), Value: slices.Clone(change.Value)}
		}
	}
	if err := applyPropertyIndexDelta(&accumulator.state.NodeIndexes, delta.CreateNodeIndexes, delta.DropNodeIndexes); err != nil {
		return fmt.Errorf("node property index operations: %w", err)
	}
	if err := applyPropertyIndexDelta(&accumulator.state.EdgeIndexes, delta.CreateEdgeIndexes, delta.DropEdgeIndexes); err != nil {
		return fmt.Errorf("edge property index operations: %w", err)
	}
	for _, node := range delta.UpsertNodes {
		if err := ValidateCreateLabels(node.Labels); err != nil {
			return fmt.Errorf("node %d labels: %w", node.ID, err)
		}
		if _, err := decodePropertyMap(node.Properties); err != nil {
			return fmt.Errorf("decode node %d properties: %w", node.ID, err)
		}
	}
	for _, edge := range delta.UpsertEdges {
		if err := ValidateEdgeType(edge.Type); err != nil {
			return fmt.Errorf("edge %d type: %w", edge.ID, err)
		}
		if _, err := decodePropertyMap(edge.Properties); err != nil {
			return fmt.Errorf("decode edge %d properties: %w", edge.ID, err)
		}
	}
	for _, id := range delta.DeleteEdges {
		edge, ok := accumulator.edges[id]
		if !ok {
			return fmt.Errorf("delete missing edge %d", id)
		}
		accumulator.incident[edge.SourceID]--
		accumulator.incident[edge.TargetID]--
		delete(accumulator.edges, id)
		delete(accumulator.edgePropertyTotals, id)
	}
	for _, node := range delta.UpsertNodes {
		delete(accumulator.nodePropertyTotals, node.ID)
		accumulator.nodes[node.ID] = node
	}
	for _, edge := range delta.UpsertEdges {
		if old, ok := accumulator.edges[edge.ID]; ok {
			accumulator.incident[old.SourceID]--
			accumulator.incident[old.TargetID]--
		}
		if accumulator.nodes[edge.SourceID].ID == 0 || accumulator.nodes[edge.TargetID].ID == 0 {
			return fmt.Errorf("edge %d references missing node", edge.ID)
		}
		accumulator.edges[edge.ID] = edge
		delete(accumulator.edgePropertyTotals, edge.ID)
		accumulator.incident[edge.SourceID]++
		accumulator.incident[edge.TargetID]++
	}
	for _, id := range delta.DeleteNodes {
		if _, ok := accumulator.nodes[id]; !ok {
			return fmt.Errorf("delete missing node %d", id)
		}
		if accumulator.incident[id] != 0 {
			return fmt.Errorf("delete node %d with incident edges", id)
		}
		delete(accumulator.nodes, id)
		delete(accumulator.nodePropertyTotals, id)
	}
	for _, id := range delta.DeleteFTS {
		if _, ok := accumulator.fts[id]; !ok {
			return fmt.Errorf("delete missing FTS record %d", id)
		}
		delete(accumulator.fts, id)
	}
	for _, record := range delta.UpsertFTS {
		if _, ok := accumulator.nodes[record.NodeID]; !ok {
			return fmt.Errorf("FTS record references missing node %d", record.NodeID)
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return fmt.Errorf("FTS record for node %d: %w", record.NodeID, err)
		}
		accumulator.fts[record.NodeID] = record
	}
	for _, id := range delta.DeleteNodes {
		if _, exists := accumulator.fts[id]; exists {
			return fmt.Errorf("delete node %d with FTS record", id)
		}
	}
	if delta.Streams != nil {
		var decodeErr error
		accumulator.streams, decodeErr = decodePersistedStreams(*delta.Streams)
		if decodeErr != nil {
			return fmt.Errorf("decode persisted streams: %w", decodeErr)
		}
	} else if len(delta.StreamOperations) != 0 {
		accumulator.streams = streams
	}
	for _, node := range delta.UpsertNodes {
		if node.ID >= delta.NextNodeID {
			return fmt.Errorf("node id %d reaches high-water mark %d", node.ID, delta.NextNodeID)
		}
	}
	for _, edge := range delta.UpsertEdges {
		if edge.ID >= delta.NextEdgeID {
			return fmt.Errorf("edge id %d reaches high-water mark %d", edge.ID, delta.NextEdgeID)
		}
	}
	accumulator.state.CommitID = delta.CommitID
	accumulator.state.NextNodeID = delta.NextNodeID
	accumulator.state.NextEdgeID = delta.NextEdgeID
	return nil
}

func applyPropertyIndexDelta(definitions *[]persistedPropertyIndexDefinition, creates, drops []persistedPropertyIndexDefinition) error {
	active := make(map[PropertyIndexDefinition]struct{}, len(*definitions))
	for _, persisted := range *definitions {
		definition := PropertyIndexDefinition{Scope: persisted.Scope, Property: persisted.Property}
		active[definition] = struct{}{}
	}
	for _, persisted := range drops {
		definition := PropertyIndexDefinition{Scope: persisted.Scope, Property: persisted.Property}
		if definition.Scope == "" || definition.Property == "" {
			return errors.New("empty definition")
		}
		if _, ok := active[definition]; !ok {
			return fmt.Errorf("drop missing index %q.%q", definition.Scope, definition.Property)
		}
		delete(active, definition)
	}
	for _, persisted := range creates {
		definition := PropertyIndexDefinition{Scope: persisted.Scope, Property: persisted.Property}
		if definition.Scope == "" || definition.Property == "" {
			return errors.New("empty definition")
		}
		if _, ok := active[definition]; ok {
			return fmt.Errorf("create existing index %q.%q", definition.Scope, definition.Property)
		}
		active[definition] = struct{}{}
	}
	*definitions = (*definitions)[:0]
	for definition := range active {
		*definitions = append(*definitions, persistedPropertyIndexDefinition{Scope: definition.Scope, Property: definition.Property})
	}
	slices.SortFunc(*definitions, func(left, right persistedPropertyIndexDefinition) int {
		if order := strings.Compare(left.Scope, right.Scope); order != 0 {
			return order
		}
		return strings.Compare(left.Property, right.Property)
	})
	return nil
}

func validateUniqueDeltaIDs[T any](deletes []uint64, upserts []T, id func(T) uint64) error {
	seen := make(map[uint64]struct{}, len(deletes)+len(upserts))
	for _, value := range deletes {
		if err := ValidateEntityID(value); err != nil {
			return err
		}
		if _, exists := seen[value]; exists {
			return fmt.Errorf("duplicate ID %d", value)
		}
		seen[value] = struct{}{}
	}
	for _, value := range upserts {
		valueID := id(value)
		if err := ValidateEntityID(valueID); err != nil {
			return err
		}
		if _, exists := seen[valueID]; exists {
			return fmt.Errorf("duplicate ID %d", valueID)
		}
		seen[valueID] = struct{}{}
	}
	return nil
}

func (accumulator *walAccumulator) persistedState() (persistedState, error) {
	state := accumulator.state
	state.AppMetadata = make([]persistedAppMetadata, 0, len(accumulator.metadata))
	metadataKeys := make([]string, 0, len(accumulator.metadata))
	for key := range accumulator.metadata {
		metadataKeys = append(metadataKeys, key)
	}
	slices.Sort(metadataKeys)
	for _, key := range metadataKeys {
		entry := accumulator.metadata[key]
		state.AppMetadata = append(state.AppMetadata, persistedAppMetadata{Key: slices.Clone(entry.Key), Value: slices.Clone(entry.Value)})
	}
	var err error
	state.Streams, err = buildPersistedStreams(accumulator.streams)
	if err != nil {
		return persistedState{}, fmt.Errorf("encode streams: %w", err)
	}
	state.Nodes = state.Nodes[:0]
	state.Edges = state.Edges[:0]
	state.FTS = state.FTS[:0]
	for _, id := range sortedMapKeys(accumulator.nodes) {
		state.Nodes = append(state.Nodes, accumulator.nodes[id])
	}
	for _, id := range sortedMapKeys(accumulator.edges) {
		state.Edges = append(state.Edges, accumulator.edges[id])
	}
	for _, id := range sortedMapKeys(accumulator.fts) {
		state.FTS = append(state.FTS, accumulator.fts[id])
	}
	return state, nil
}

func sortedMapKeys[T any](values map[uint64]T) []uint64 {
	ids := make([]uint64, 0, len(values))
	for id := range values {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func buildPersistedState(graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64) (persistedState, error) {
	if nextNodeID == 0 {
		nextNodeID = 1
	}
	if nextEdgeID == 0 {
		nextEdgeID = 1
	}
	if err := ValidateIDHighWater(nextNodeID); err != nil {
		return persistedState{}, err
	}
	if err := ValidateIDHighWater(nextEdgeID); err != nil {
		return persistedState{}, err
	}
	if err := ensureDatabaseID(graph); err != nil {
		return persistedState{}, err
	}
	snapshot := persistedState{
		DatabaseID:       graph.DatabaseID,
		VectorDimensions: graph.VectorDimensions,
		CommitID:         commitID,
		NextNodeID:       nextNodeID,
		NextEdgeID:       nextEdgeID,
		AppMetadata:      nil,
		Nodes:            make([]persistedNode, 0, graph.Nodes.Len()),
		Edges:            make([]persistedEdge, 0, graph.Edges.Len()),
		FTS:              make([]persistedFTS, 0, graph.FTS.Len()),
		NodeIndexes:      persistedPropertyIndexes(graph.NodeProperties),
		EdgeIndexes:      persistedPropertyIndexes(graph.EdgeProperties),
	}
	var err error
	snapshot.AppMetadata, err = buildPersistedAppMetadata(graph.AppMetadata)
	if err != nil {
		return persistedState{}, err
	}
	streams, err := buildPersistedStreams(graph.Streams)
	if err != nil {
		return persistedState{}, fmt.Errorf("encode streams: %w", err)
	}
	snapshot.Streams = streams

	for _, nodeID := range SortedNodeIDs(graph) {
		node := graph.Nodes.Get(nodeID)
		if node == nil || node.ID != nodeID {
			return persistedState{}, fmt.Errorf("node key %d does not match record", nodeID)
		}
		if err := ValidateEntityID(node.ID); err != nil {
			return persistedState{}, err
		}
		if err := ValidateCreateLabels(node.Labels); err != nil {
			return persistedState{}, fmt.Errorf("encode node %d labels: %w", nodeID, err)
		}
		props, err := encodePropertyStorage(node.Properties)
		if err != nil {
			return persistedState{}, fmt.Errorf("encode node %d properties: %w", nodeID, err)
		}
		snapshot.Nodes = append(snapshot.Nodes, persistedNode{
			ID:         node.ID,
			Labels:     CloneStrings(node.Labels),
			Properties: props,
		})
	}
	for _, edgeID := range SortedEdgeIDs(graph) {
		edge := graph.Edges.Get(edgeID)
		if edge == nil || edge.ID != edgeID {
			return persistedState{}, fmt.Errorf("edge key %d does not match record", edgeID)
		}
		if err := ValidateEntityID(edge.ID); err != nil {
			return persistedState{}, err
		}
		if err := ValidateEntityID(edge.SourceID); err != nil {
			return persistedState{}, err
		}
		if err := ValidateEntityID(edge.TargetID); err != nil {
			return persistedState{}, err
		}
		if err := ValidateEdgeType(edge.Type); err != nil {
			return persistedState{}, fmt.Errorf("encode edge %d type: %w", edgeID, err)
		}
		props, err := encodePropertyStorage(edge.Properties)
		if err != nil {
			return persistedState{}, fmt.Errorf("encode edge %d properties: %w", edgeID, err)
		}
		snapshot.Edges = append(snapshot.Edges, persistedEdge{
			ID:         edge.ID,
			SourceID:   edge.SourceID,
			TargetID:   edge.TargetID,
			Type:       edge.Type,
			Properties: props,
		})
	}
	for nodeID, record := range graph.FTS.All() {
		if err := ValidateEntityID(nodeID); err != nil {
			return persistedState{}, err
		}
		if record == nil {
			return persistedState{}, fmt.Errorf("FTS record %d is nil", nodeID)
		}
		if graph.Nodes.Get(nodeID) == nil {
			return persistedState{}, fmt.Errorf("FTS record %d references missing node", nodeID)
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return persistedState{}, fmt.Errorf("encode FTS record for node %d: %w", nodeID, err)
		}
	}
	for _, nodeID := range SortedNodeIDs(graph) {
		record := graph.FTS.Get(nodeID)
		if record == nil {
			continue
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return persistedState{}, fmt.Errorf("encode FTS record for node %d: %w", nodeID, err)
		}
		snapshot.FTS = append(snapshot.FTS, persistedFTS{NodeID: nodeID, Text: record.Text})
	}
	return snapshot, nil
}

func buildPersistedAppMetadata(metadata *AppMetadata) ([]persistedAppMetadata, error) {
	keys := make([]string, 0, metadata.Len())
	for key := range metadata.All() {
		if len(key) == 0 || len(key) > maxAppMetadataKeyBytes {
			return nil, errors.New("invalid application metadata key length")
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	persisted := make([]persistedAppMetadata, 0, len(keys))
	for _, key := range keys {
		value, _ := metadata.Get(key)
		persisted = append(persisted, persistedAppMetadata{Key: []byte(key), Value: slices.Clone(value)})
	}
	return persisted, nil
}

func persistedPropertyIndexes(indexes PropertyIndexes) []persistedPropertyIndexDefinition {
	definitions := make([]persistedPropertyIndexDefinition, 0)
	for definition := range indexes.Definitions() {
		definitions = append(definitions, persistedPropertyIndexDefinition{Scope: definition.Scope, Property: definition.Property})
	}
	slices.SortFunc(definitions, func(left, right persistedPropertyIndexDefinition) int {
		if order := strings.Compare(left.Scope, right.Scope); order != 0 {
			return order
		}
		return strings.Compare(left.Property, right.Property)
	})
	return definitions
}

func buildPersistedDelta(graph *GraphState, nextNodeID uint64, nextEdgeID uint64, commitID uint64, changes GraphDelta) (persistedDelta, error) {
	return buildPersistedDeltaWithMetadataOwnership(graph, nextNodeID, nextEdgeID, commitID, changes, true)
}

// Page commits encode the delta synchronously before returning to their caller.
// Their private temporary may borrow metadata bytes; general WAL deltas own them.
func buildPersistedPageDelta(graph *GraphState, nextNodeID, nextEdgeID, commitID uint64, changes GraphDelta) (persistedDelta, error) {
	return buildPersistedDeltaWithMetadataOwnership(graph, nextNodeID, nextEdgeID, commitID, changes, false)
}

func buildPersistedDeltaWithMetadataOwnership(graph *GraphState, nextNodeID, nextEdgeID, commitID uint64, changes GraphDelta, ownMetadata bool) (persistedDelta, error) {
	if nextNodeID == 0 {
		nextNodeID = 1
	}
	if nextEdgeID == 0 {
		nextEdgeID = 1
	}
	if err := ValidateIDHighWater(nextNodeID); err != nil {
		return persistedDelta{}, err
	}
	if err := ValidateIDHighWater(nextEdgeID); err != nil {
		return persistedDelta{}, err
	}
	for _, ids := range [][]uint64{changes.UpsertNodes, changes.DeleteNodes, changes.UpsertEdges, changes.DeleteEdges, changes.UpsertFTS, changes.DeleteFTS} {
		for _, id := range ids {
			if err := ValidateEntityID(id); err != nil {
				return persistedDelta{}, err
			}
		}
	}
	if err := ensureDatabaseID(graph); err != nil {
		return persistedDelta{}, err
	}
	delta := persistedDelta{
		DatabaseID:  graph.DatabaseID,
		CommitID:    commitID,
		NextNodeID:  nextNodeID,
		NextEdgeID:  nextEdgeID,
		DeleteNodes: slices.Clone(changes.DeleteNodes),
		DeleteEdges: slices.Clone(changes.DeleteEdges),
		DeleteFTS:   slices.Clone(changes.DeleteFTS),
	}
	if hasPropertyKeys(changes.NodePropertyKeys) || hasPropertyKeys(changes.EdgePropertyKeys) {
		if err := validateUniqueDeltaIDs(changes.DeleteNodes, changes.UpsertNodes, func(id uint64) uint64 { return id }); err != nil {
			return persistedDelta{}, fmt.Errorf("node operations: %w", err)
		}
		if err := validateUniqueDeltaIDs(changes.DeleteEdges, changes.UpsertEdges, func(id uint64) uint64 { return id }); err != nil {
			return persistedDelta{}, fmt.Errorf("edge operations: %w", err)
		}
		nodeUpserts := make(map[uint64]struct{}, len(changes.UpsertNodes))
		for _, id := range changes.UpsertNodes {
			nodeUpserts[id] = struct{}{}
		}
		nodeDeletes := make(map[uint64]struct{}, len(changes.DeleteNodes))
		for _, id := range changes.DeleteNodes {
			nodeDeletes[id] = struct{}{}
		}
		edgeUpserts := make(map[uint64]struct{}, len(changes.UpsertEdges))
		for _, id := range changes.UpsertEdges {
			edgeUpserts[id] = struct{}{}
		}
		edgeDeletes := make(map[uint64]struct{}, len(changes.DeleteEdges))
		for _, id := range changes.DeleteEdges {
			edgeDeletes[id] = struct{}{}
		}
		for id, keys := range changes.NodePropertyKeys {
			if len(keys) != 0 {
				if _, ok := nodeUpserts[id]; !ok {
					return persistedDelta{}, fmt.Errorf("node property patch %d is not an upsert", id)
				}
				if _, ok := nodeDeletes[id]; ok {
					return persistedDelta{}, fmt.Errorf("node property patch %d is also deleted", id)
				}
			}
		}
		for id, keys := range changes.EdgePropertyKeys {
			if len(keys) != 0 {
				if _, ok := edgeUpserts[id]; !ok {
					return persistedDelta{}, fmt.Errorf("edge property patch %d is not an upsert", id)
				}
				if _, ok := edgeDeletes[id]; ok {
					return persistedDelta{}, fmt.Errorf("edge property patch %d is also deleted", id)
				}
			}
		}
	}
	if len(changes.AppMetadata) != 0 {
		delta.AppMetadata = make([]persistedAppMetadataChange, 0, len(changes.AppMetadata))
	}
	for _, change := range changes.AppMetadata {
		if len(change.Key) == 0 || len(change.Key) > maxAppMetadataKeyBytes {
			return persistedDelta{}, errors.New("invalid application metadata key length")
		}
		key, value := change.Key, change.Value
		if ownMetadata {
			key, value = slices.Clone(key), slices.Clone(value)
		}
		delta.AppMetadata = append(delta.AppMetadata, persistedAppMetadataChange{Key: key, Value: value, Delete: change.Delete})
	}
	slices.SortFunc(delta.AppMetadata, func(left, right persistedAppMetadataChange) int {
		return bytes.Compare(left.Key, right.Key)
	})
	for i := 1; i < len(delta.AppMetadata); i++ {
		if bytes.Equal(delta.AppMetadata[i-1].Key, delta.AppMetadata[i].Key) {
			return persistedDelta{}, errors.New("duplicate application metadata change")
		}
	}
	slices.Sort(delta.DeleteNodes)
	slices.Sort(delta.DeleteEdges)
	slices.Sort(delta.DeleteFTS)
	delta.CreateNodeIndexes = persistedPropertyIndexDefinitions(changes.CreateNodeIndexes)
	delta.DropNodeIndexes = persistedPropertyIndexDefinitions(changes.DropNodeIndexes)
	delta.CreateEdgeIndexes = persistedPropertyIndexDefinitions(changes.CreateEdgeIndexes)
	delta.DropEdgeIndexes = persistedPropertyIndexDefinitions(changes.DropEdgeIndexes)
	if len(changes.StreamOperations) != 0 {
		operations, err := BuildPersistedStreamOperations(changes.StreamOperations)
		if err != nil {
			return persistedDelta{}, fmt.Errorf("encode stream operations: %w", err)
		}
		delta.StreamOperations = operations
	} else if changes.StreamsChanged {
		streams, err := buildPersistedStreams(graph.Streams)
		if err != nil {
			return persistedDelta{}, fmt.Errorf("encode streams: %w", err)
		}
		delta.Streams = &streams
	}
	for _, nodeID := range sortedIDs(changes.UpsertNodes) {
		node := graph.Nodes.Get(nodeID)
		if node == nil {
			return persistedDelta{}, fmt.Errorf("WAL delta node %d does not exist", nodeID)
		}
		if node.ID != nodeID {
			return persistedDelta{}, fmt.Errorf("WAL delta node key %d does not match record ID %d", nodeID, node.ID)
		}
		if err := ValidateEntityID(node.ID); err != nil {
			return persistedDelta{}, err
		}
		if err := ValidateCreateLabels(node.Labels); err != nil {
			return persistedDelta{}, fmt.Errorf("encode node %d labels: %w", nodeID, err)
		}
		if keys, patch := changes.NodePropertyKeys[nodeID]; patch && len(keys) != 0 {
			change, err := buildPersistedPropertyChange(node.ID, keys, node.Properties)
			if err != nil {
				return persistedDelta{}, fmt.Errorf("encode node %d property patch: %w", nodeID, err)
			}
			delta.NodePropertyChanges = append(delta.NodePropertyChanges, change)
			continue
		}
		props, err := encodePropertyStorage(node.Properties)
		if err != nil {
			return persistedDelta{}, fmt.Errorf("encode node %d properties: %w", nodeID, err)
		}
		delta.UpsertNodes = append(delta.UpsertNodes, persistedNode{ID: node.ID, Labels: CloneStrings(node.Labels), Properties: props})
	}
	for _, edgeID := range sortedIDs(changes.UpsertEdges) {
		edge := graph.Edges.Get(edgeID)
		if edge == nil {
			return persistedDelta{}, fmt.Errorf("WAL delta edge %d does not exist", edgeID)
		}
		if edge.ID != edgeID {
			return persistedDelta{}, fmt.Errorf("WAL delta edge key %d does not match record ID %d", edgeID, edge.ID)
		}
		if err := ValidateEntityID(edge.ID); err != nil {
			return persistedDelta{}, err
		}
		if err := ValidateEntityID(edge.SourceID); err != nil {
			return persistedDelta{}, err
		}
		if err := ValidateEntityID(edge.TargetID); err != nil {
			return persistedDelta{}, err
		}
		if err := ValidateEdgeType(edge.Type); err != nil {
			return persistedDelta{}, fmt.Errorf("encode edge %d type: %w", edgeID, err)
		}
		if keys, patch := changes.EdgePropertyKeys[edgeID]; patch && len(keys) != 0 {
			change, err := buildPersistedPropertyChange(edge.ID, keys, edge.Properties)
			if err != nil {
				return persistedDelta{}, fmt.Errorf("encode edge %d property patch: %w", edgeID, err)
			}
			delta.EdgePropertyChanges = append(delta.EdgePropertyChanges, change)
			continue
		}
		props, err := encodePropertyStorage(edge.Properties)
		if err != nil {
			return persistedDelta{}, fmt.Errorf("encode edge %d properties: %w", edgeID, err)
		}
		delta.UpsertEdges = append(delta.UpsertEdges, persistedEdge{ID: edge.ID, SourceID: edge.SourceID, TargetID: edge.TargetID, Type: edge.Type, Properties: props})
	}
	for _, nodeID := range sortedIDs(changes.UpsertFTS) {
		record := graph.FTS.Get(nodeID)
		if record == nil {
			return persistedDelta{}, fmt.Errorf("WAL delta FTS node %d does not exist", nodeID)
		}
		if err := ValidateEntityID(nodeID); err != nil {
			return persistedDelta{}, err
		}
		if err := ValidateFTSText(record.Text); err != nil {
			return persistedDelta{}, fmt.Errorf("encode FTS record for node %d: %w", nodeID, err)
		}
		delta.UpsertFTS = append(delta.UpsertFTS, persistedFTS{NodeID: nodeID, Text: record.Text})
	}
	return delta, nil
}

func persistedPropertyIndexDefinitions(definitions []PropertyIndexDefinition) []persistedPropertyIndexDefinition {
	persisted := make([]persistedPropertyIndexDefinition, len(definitions))
	for index, definition := range definitions {
		persisted[index] = persistedPropertyIndexDefinition{Scope: definition.Scope, Property: definition.Property}
	}
	slices.SortFunc(persisted, func(left, right persistedPropertyIndexDefinition) int {
		if order := strings.Compare(left.Scope, right.Scope); order != 0 {
			return order
		}
		return strings.Compare(left.Property, right.Property)
	})
	return persisted
}

func EstimateSnapshotBytes(graph *GraphState) (uint64, error) {
	size := uint64(4096)
	for key, value := range graph.AppMetadata.All() {
		size = snapshotAdd(size, appMetadataSnapshotBytes(key, value))
	}
	if err := graph.VisitNodes(context.Background(), func(record *NodeRecord) error {
		recordSize, err := nodeSnapshotBytes(record)
		if err != nil {
			return err
		}
		size = snapshotAdd(size, recordSize)
		return nil
	}); err != nil {
		return 0, err
	}
	if err := graph.VisitEdges(context.Background(), func(record *EdgeRecord) error {
		recordSize, err := edgeSnapshotBytes(record)
		if err != nil {
			return err
		}
		size = snapshotAdd(size, recordSize)
		return nil
	}); err != nil {
		return 0, err
	}
	if err := graph.VisitFTS(context.Background(), func(id uint64, record *FTSRecord) error {
		size = snapshotAdd(size, ftsSnapshotBytes(id, record.Text))
		return nil
	}); err != nil {
		return 0, err
	}
	for definition := range graph.NodeProperties.Definitions() {
		size = snapshotAdd(size, propertyIndexSnapshotBytes(definition))
	}
	for definition := range graph.EdgeProperties.Definitions() {
		size = snapshotAdd(size, propertyIndexSnapshotBytes(definition))
	}
	size = snapshotAdd(size, streamStoreSnapshotBytes(graph.Streams))
	return size, nil
}

func ApplyDeltaSnapshotBytes(base *GraphState, graph *GraphState, changes GraphDelta) (uint64, error) {
	size := base.SnapshotBytes
	adjust := func(oldSize uint64, newSize uint64) error {
		if oldSize > size {
			return errors.New("snapshot size accounting underflow")
		}
		size = snapshotAdd(size-oldSize, newSize)
		return nil
	}
	for _, change := range changes.AppMetadata {
		key := string(change.Key)
		oldSize := uint64(0)
		if old, exists := base.AppMetadata.Get(key); exists {
			oldSize = appMetadataSnapshotBytes(key, old)
		}
		newSize := uint64(0)
		if !change.Delete {
			value, exists := graph.AppMetadata.Get(key)
			if !exists {
				return 0, errors.New("application metadata delta value is missing")
			}
			newSize = appMetadataSnapshotBytes(key, value)
		}
		if err := adjust(oldSize, newSize); err != nil {
			return 0, err
		}
	}
	for _, id := range changes.UpsertNodes {
		oldSize, newSize := uint64(0), uint64(0)
		var err error
		if old := base.Nodes.Get(id); old != nil {
			oldSize, err = nodeSnapshotBytes(old)
		}
		if err == nil {
			newSize, err = nodeSnapshotBytes(graph.Nodes.Get(id))
		}
		if err != nil {
			return 0, err
		}
		if err := adjust(oldSize, newSize); err != nil {
			return 0, err
		}
	}
	for _, id := range changes.DeleteNodes {
		if old := base.Nodes.Get(id); old != nil {
			oldSize, err := nodeSnapshotBytes(old)
			if err != nil {
				return 0, err
			}
			if err := adjust(oldSize, 0); err != nil {
				return 0, err
			}
		}
	}
	for _, id := range changes.UpsertEdges {
		oldSize, newSize := uint64(0), uint64(0)
		var err error
		if old := base.Edges.Get(id); old != nil {
			oldSize, err = edgeSnapshotBytes(old)
		}
		if err == nil {
			newSize, err = edgeSnapshotBytes(graph.Edges.Get(id))
		}
		if err != nil {
			return 0, err
		}
		if err := adjust(oldSize, newSize); err != nil {
			return 0, err
		}
	}
	for _, id := range changes.DeleteEdges {
		if old := base.Edges.Get(id); old != nil {
			oldSize, err := edgeSnapshotBytes(old)
			if err != nil {
				return 0, err
			}
			if err := adjust(oldSize, 0); err != nil {
				return 0, err
			}
		}
	}
	for _, id := range changes.UpsertFTS {
		oldSize, newSize := uint64(0), uint64(0)
		if old := base.FTS.Get(id); old != nil {
			oldSize = ftsSnapshotBytes(id, old.Text)
		}
		if record := graph.FTS.Get(id); record != nil {
			newSize = ftsSnapshotBytes(id, record.Text)
		}
		if err := adjust(oldSize, newSize); err != nil {
			return 0, err
		}
	}
	for _, id := range changes.DeleteFTS {
		if old := base.FTS.Get(id); old != nil {
			oldSize := ftsSnapshotBytes(id, old.Text)
			if err := adjust(oldSize, 0); err != nil {
				return 0, err
			}
		}
	}
	for _, definition := range changes.CreateNodeIndexes {
		if err := adjust(0, propertyIndexSnapshotBytes(definition)); err != nil {
			return 0, err
		}
	}
	for _, definition := range changes.DropNodeIndexes {
		if err := adjust(propertyIndexSnapshotBytes(definition), 0); err != nil {
			return 0, err
		}
	}
	for _, definition := range changes.CreateEdgeIndexes {
		if err := adjust(0, propertyIndexSnapshotBytes(definition)); err != nil {
			return 0, err
		}
	}
	for _, definition := range changes.DropEdgeIndexes {
		if err := adjust(propertyIndexSnapshotBytes(definition), 0); err != nil {
			return 0, err
		}
	}
	if changes.StreamsChanged {
		if err := adjust(streamStoreSnapshotBytes(base.Streams), streamStoreSnapshotBytes(graph.Streams)); err != nil {
			return 0, err
		}
	}
	return size, nil
}

func appMetadataSnapshotBytes(key string, value []byte) uint64 {
	return snapshotAdd(64, snapshotAdd(base64SnapshotBytes(uint64(len(key))), base64SnapshotBytes(uint64(len(value)))))
}

func base64SnapshotBytes(length uint64) uint64 {
	return snapshotMul((snapshotAdd(length, 2) / 3), 4)
}

func propertyIndexSnapshotBytes(definition PropertyIndexDefinition) uint64 {
	return snapshotAdd(64, snapshotAdd(snapshotMul(uint64(len(definition.Scope)), 6), snapshotMul(uint64(len(definition.Property)), 6)))
}

func nodeSnapshotBytes(node *NodeRecord) (uint64, error) {
	size := snapshotAdd(128, estimatePropertyStorageBytes(node.Properties))
	for _, label := range node.Labels {
		size = snapshotAdd(size, snapshotAdd(snapshotMul(uint64(len(label)), 6), 8))
	}
	return size, nil
}

func edgeSnapshotBytes(edge *EdgeRecord) (uint64, error) {
	return snapshotAdd(snapshotAdd(192, snapshotMul(uint64(len(edge.Type)), 6)), estimatePropertyStorageBytes(edge.Properties)), nil
}

func estimatePropertyStorageBytes(properties Properties) uint64 {
	size := uint64(64)
	for key, value := range properties.All() {
		size = snapshotAdd(size, snapshotAdd(snapshotAdd(snapshotMul(uint64(len(key)), 6), 64), estimateValueBytes(value)))
	}
	return size
}

func estimatePropertyMapBytes(properties map[string]any) uint64 {
	size := uint64(64)
	for key, value := range properties {
		size = snapshotAdd(size, snapshotAdd(snapshotAdd(snapshotMul(uint64(len(key)), 6), 64), estimateValueBytes(value)))
	}
	return size
}

func estimateValueBytes(value any) uint64 {
	switch value := value.(type) {
	case nil, bool, int64, float64:
		return 64
	case string:
		return snapshotAdd(snapshotMul(uint64(len(value)), 6), 64)
	case []byte:
		return snapshotAdd(snapshotMul(uint64(len(value)), 2), 64)
	case []float32:
		return snapshotAdd(snapshotMul(uint64(len(value)), 32), 64)
	case []any:
		size := uint64(64)
		for _, item := range value {
			size = snapshotAdd(size, snapshotAdd(estimateValueBytes(item), 8))
		}
		return size
	case map[string]any:
		return estimatePropertyMapBytes(value)
	default:
		return 256
	}
}

func ftsSnapshotBytes(nodeID uint64, text string) uint64 {
	return snapshotAdd(snapshotAdd(snapshotMul(uint64(len(text)), 6), 64), uint64(len(strconv.FormatUint(nodeID, 10))))
}

func snapshotAdd(left, right uint64) uint64 {
	if right > ^uint64(0)-left {
		return ^uint64(0)
	}
	return left + right
}

func snapshotMul(left, right uint64) uint64 {
	if left != 0 && right > ^uint64(0)/left {
		return ^uint64(0)
	}
	return left * right
}

func sortedIDs(ids []uint64) []uint64 {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	return ids
}

func decodePersistedState(snapshot persistedState) (*GraphState, uint64, uint64, uint64, error) {
	return decodePersistedStateContext(context.Background(), snapshot, ^uint64(0), ^uint64(0))
}

func decodePersistedStateContext(ctx context.Context, snapshot persistedState, maxDerivedWork, maxDerivedBytes uint64) (*GraphState, uint64, uint64, uint64, error) {
	// Zero was omitted by early JSON snapshots; retain that compatibility.
	if snapshot.NextNodeID == 0 {
		snapshot.NextNodeID = 1
	}
	if snapshot.NextEdgeID == 0 {
		snapshot.NextEdgeID = 1
	}
	if err := ValidateIDHighWater(snapshot.NextNodeID); err != nil {
		return nil, 0, 0, 0, err
	}
	if err := ValidateIDHighWater(snapshot.NextEdgeID); err != nil {
		return nil, 0, 0, 0, err
	}
	budget := derivedIndexBudget{ctx: ctx, maxWork: maxDerivedWork, maxBytes: maxDerivedBytes}
	graph := NewGraphState()
	if snapshot.DatabaseID == "" {
		if err := ensureDatabaseID(graph); err != nil {
			return nil, 0, 0, 0, err
		}
	} else {
		if err := validateDatabaseID(snapshot.DatabaseID); err != nil {
			return nil, 0, 0, 0, err
		}
		graph.DatabaseID = snapshot.DatabaseID
	}
	graph.VectorDimensions = snapshot.VectorDimensions
	for _, entry := range snapshot.AppMetadata {
		if len(entry.Key) == 0 || len(entry.Key) > maxAppMetadataKeyBytes {
			return nil, 0, 0, 0, errors.New("invalid stored application metadata key length")
		}
		key := string(entry.Key)
		if _, exists := graph.AppMetadata.Get(key); exists {
			return nil, 0, 0, 0, errors.New("duplicate stored application metadata key")
		}
		graph.AppMetadata.Set(key, slices.Clone(entry.Value))
	}
	var maxNodeID uint64
	for index, storedNode := range snapshot.Nodes {
		if index&255 == 0 {
			if err := budget.check(); err != nil {
				return nil, 0, 0, 0, err
			}
		}
		if err := ValidateEntityID(storedNode.ID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored node %d: %w", storedNode.ID, err)
		}
		if err := ValidateCreateLabels(storedNode.Labels); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored node %d labels: %w", storedNode.ID, err)
		}
		if graph.Nodes.Get(storedNode.ID) != nil {
			return nil, 0, 0, 0, fmt.Errorf("duplicate stored node id %d", storedNode.ID)
		}
		props, err := decodePropertyStorage(storedNode.Properties)
		if err != nil {
			return nil, 0, 0, 0, fmt.Errorf("decode node %d properties: %w", storedNode.ID, err)
		}
		labels := InternStrings(storedNode.Labels)
		// Preserve recovery's empty-label convention.
		if len(labels) == 0 {
			labels = nil
		}
		graph.Nodes.Set(storedNode.ID, &NodeRecord{
			ID:         storedNode.ID,
			Labels:     labels,
			Properties: props,
		})
		for _, label := range storedNode.Labels {
			if err := budget.add(1, uint64(len(label))+128); err != nil {
				return nil, 0, 0, 0, err
			}
			graph.Labels.Add(label, storedNode.ID)
		}
		maxNodeID = max(maxNodeID, storedNode.ID)
	}
	var maxEdgeID uint64
	for index, storedEdge := range snapshot.Edges {
		if index&255 == 0 {
			if err := budget.check(); err != nil {
				return nil, 0, 0, 0, err
			}
		}
		if err := ValidateEntityID(storedEdge.ID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored edge %d: %w", storedEdge.ID, err)
		}
		if err := ValidateEntityID(storedEdge.SourceID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored edge source %d: %w", storedEdge.SourceID, err)
		}
		if err := ValidateEntityID(storedEdge.TargetID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored edge target %d: %w", storedEdge.TargetID, err)
		}
		if err := ValidateEdgeType(storedEdge.Type); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored edge %d type: %w", storedEdge.ID, err)
		}
		if graph.Edges.Get(storedEdge.ID) != nil {
			return nil, 0, 0, 0, fmt.Errorf("duplicate stored edge id %d", storedEdge.ID)
		}
		if graph.Nodes.Get(storedEdge.SourceID) == nil || graph.Nodes.Get(storedEdge.TargetID) == nil {
			return nil, 0, 0, 0, fmt.Errorf("stored edge %d references missing node", storedEdge.ID)
		}
		props, err := decodePropertyStorage(storedEdge.Properties)
		if err != nil {
			return nil, 0, 0, 0, fmt.Errorf("decode edge %d properties: %w", storedEdge.ID, err)
		}
		graph.Edges.Set(storedEdge.ID, &EdgeRecord{
			ID:         storedEdge.ID,
			SourceID:   storedEdge.SourceID,
			TargetID:   storedEdge.TargetID,
			Type:       InternString(storedEdge.Type),
			Properties: props,
		})
		if err := budget.add(3, uint64(len(storedEdge.Type))+160); err != nil {
			return nil, 0, 0, 0, err
		}
		graph.EdgeTypes.Add(storedEdge.Type, storedEdge.ID)
		graph.Outgoing.Set(storedEdge.SourceID, graph.Outgoing.Get(storedEdge.SourceID).Append(storedEdge.ID))
		graph.Incoming.Set(storedEdge.TargetID, graph.Incoming.Get(storedEdge.TargetID).Append(storedEdge.ID))
		maxEdgeID = max(maxEdgeID, storedEdge.ID)
	}
	for _, stored := range snapshot.NodeIndexes {
		definition := PropertyIndexDefinition{Scope: stored.Scope, Property: stored.Property}
		if definition.Scope == "" || definition.Property == "" {
			return nil, 0, 0, 0, errors.New("stored node property index has an empty definition")
		}
		if !graph.NodeProperties.Create(definition) {
			return nil, 0, 0, 0, errors.New("duplicate stored node property index")
		}
		if err := budget.add(1, uint64(len(definition.Scope)+len(definition.Property))+192); err != nil {
			return nil, 0, 0, 0, err
		}
		for nodeID := range graph.Labels.All(definition.Scope) {
			if err := budget.add(1, 0); err != nil {
				return nil, 0, 0, 0, err
			}
			node := graph.Nodes.Get(nodeID)
			value, ok := node.Properties.Lookup(definition.Property)
			if !ok {
				continue
			}
			valueBytes := estimateValueBytes(value)
			if err := budget.add(max(uint64(1), valueBytes), snapshotAdd(valueBytes, 192)); err != nil {
				return nil, 0, 0, 0, err
			}
			if err := graph.NodeProperties.Add(definition, value, nodeID); err != nil {
				return nil, 0, 0, 0, err
			}
		}
	}
	for _, stored := range snapshot.EdgeIndexes {
		definition := PropertyIndexDefinition{Scope: stored.Scope, Property: stored.Property}
		if definition.Scope == "" || definition.Property == "" {
			return nil, 0, 0, 0, errors.New("stored edge property index has an empty definition")
		}
		if !graph.EdgeProperties.Create(definition) {
			return nil, 0, 0, 0, errors.New("duplicate stored edge property index")
		}
		if err := budget.add(1, uint64(len(definition.Scope)+len(definition.Property))+192); err != nil {
			return nil, 0, 0, 0, err
		}
		for edgeID := range graph.EdgeTypes.All(definition.Scope) {
			if err := budget.add(1, 0); err != nil {
				return nil, 0, 0, 0, err
			}
			edge := graph.Edges.Get(edgeID)
			value, ok := edge.Properties.Lookup(definition.Property)
			if !ok {
				continue
			}
			valueBytes := estimateValueBytes(value)
			if err := budget.add(max(uint64(1), valueBytes), snapshotAdd(valueBytes, 192)); err != nil {
				return nil, 0, 0, 0, err
			}
			if err := graph.EdgeProperties.Add(definition, value, edgeID); err != nil {
				return nil, 0, 0, 0, err
			}
		}
	}
	for index, storedFTS := range snapshot.FTS {
		if index&255 == 0 {
			if err := budget.check(); err != nil {
				return nil, 0, 0, 0, err
			}
		}
		if err := ValidateEntityID(storedFTS.NodeID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored FTS node %d: %w", storedFTS.NodeID, err)
		}
		if graph.Nodes.Get(storedFTS.NodeID) == nil {
			return nil, 0, 0, 0, fmt.Errorf("stored FTS record references missing node %d", storedFTS.NodeID)
		}
		if graph.FTS.Get(storedFTS.NodeID) != nil {
			return nil, 0, 0, 0, fmt.Errorf("duplicate stored FTS node id %d", storedFTS.NodeID)
		}
		if err := ValidateFTSText(storedFTS.Text); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("stored FTS record for node %d: %w", storedFTS.NodeID, err)
		}
		estimatedWork := multiplySaturated(uint64(len(storedFTS.Text)), 2)
		if budget.work > budget.maxWork || estimatedWork > budget.maxWork-budget.work {
			return nil, 0, 0, 0, ErrDerivedIndexResourceLimit
		}
		remainingBytes := budget.maxBytes - min(budget.bytes, budget.maxBytes)
		tokens, err := search.TokenizeContextWithLimit(ctx, storedFTS.Text, remainingBytes)
		if err != nil {
			if errors.Is(err, search.ErrTokenizationLimit) {
				return nil, 0, 0, 0, ErrDerivedIndexResourceLimit
			}
			return nil, 0, 0, 0, err
		}
		work, logicalBytes := FTSDerivedCost(storedFTS.Text, tokens)
		if err := budget.add(work, logicalBytes); err != nil {
			return nil, 0, 0, 0, err
		}
		graph.FTS.Set(storedFTS.NodeID, &FTSRecord{Text: storedFTS.Text, Tokens: tokens})
		for _, token := range tokens {
			graph.FTSTokens.Add(token, storedFTS.NodeID)
		}
	}
	streams, err := decodePersistedStreams(snapshot.Streams)
	if err != nil {
		return nil, 0, 0, 0, fmt.Errorf("decode streams: %w", err)
	}
	graph.Streams = streams

	nextNodeID := snapshot.NextNodeID
	if nextNodeID <= maxNodeID {
		if maxNodeID == ^uint64(0) {
			return nil, 0, 0, 0, errors.New("node id space exhausted")
		}
		nextNodeID = maxNodeID + 1
	}
	nextEdgeID := snapshot.NextEdgeID
	if nextEdgeID <= maxEdgeID {
		if maxEdgeID == ^uint64(0) {
			return nil, 0, 0, 0, errors.New("edge id space exhausted")
		}
		nextEdgeID = maxEdgeID + 1
	}
	snapshotBytes, err := EstimateSnapshotBytes(graph)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	graph.SnapshotBytes = snapshotBytes
	graph.DerivedIndexWork, graph.DerivedIndexLogicalBytes = budget.work, budget.bytes
	return graph, nextNodeID, nextEdgeID, snapshot.CommitID, nil
}

func propertyIndexBudget(graph *GraphState) (uint64, uint64) {
	var work, bytes uint64
	for def := range graph.NodeProperties.Definitions() {
		work, bytes = addSaturated(work, 1), addSaturated(bytes, uint64(len(def.Scope)+len(def.Property))+192)
		for id := range graph.Labels.All(def.Scope) {
			work = addSaturated(work, 1)
			if value, ok := graph.Nodes.Get(id).Properties.Lookup(def.Property); ok {
				v := estimateValueBytes(value)
				work = addSaturated(work, max(uint64(1), v))
				bytes = addSaturated(bytes, v+192)
			}
		}
	}
	for def := range graph.EdgeProperties.Definitions() {
		work, bytes = addSaturated(work, 1), addSaturated(bytes, uint64(len(def.Scope)+len(def.Property))+192)
		for id := range graph.EdgeTypes.All(def.Scope) {
			work = addSaturated(work, 1)
			if value, ok := graph.Edges.Get(id).Properties.Lookup(def.Property); ok {
				v := estimateValueBytes(value)
				work = addSaturated(work, max(uint64(1), v))
				bytes = addSaturated(bytes, v+192)
			}
		}
	}
	return work, bytes
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader *contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(buffer[:min(len(buffer), 64<<10)])
}

func unmarshalContext(ctx context.Context, data []byte, value any) error {
	return json.NewDecoder(&contextReader{ctx: ctx, reader: bytes.NewReader(data)}).Decode(value)
}

type derivedIndexBudget struct {
	ctx               context.Context
	maxWork, maxBytes uint64
	work, bytes       uint64
}

func (budget *derivedIndexBudget) check() error { return budget.ctx.Err() }

func (budget *derivedIndexBudget) add(work, bytes uint64) error {
	budget.work = addSaturated(budget.work, work)
	budget.bytes = addSaturated(budget.bytes, bytes)
	if budget.work > budget.maxWork || budget.bytes > budget.maxBytes {
		return ErrDerivedIndexResourceLimit
	}
	return budget.check()
}

func addSaturated(left, right uint64) uint64 {
	if right > ^uint64(0)-left {
		return ^uint64(0)
	}
	return left + right
}

func multiplySaturated(left, right uint64) uint64 {
	if left != 0 && right > ^uint64(0)/left {
		return ^uint64(0)
	}
	return left * right
}

func ensureDatabaseID(graph *GraphState) error {
	if graph.DatabaseID != "" {
		return validateDatabaseID(graph.DatabaseID)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("generate database ID: %w", err)
	}
	graph.DatabaseID = hex.EncodeToString(id[:])
	return nil
}

// EnsureDatabaseID assigns the durable identity required before publishing a
// new database layout owner.
func EnsureDatabaseID(graph *GraphState) error {
	return ensureDatabaseID(graph)
}

func validateDatabaseID(id string) error {
	if len(id) != 32 {
		return fmt.Errorf("invalid database ID %q", id)
	}
	for index := range len(id) {
		char := id[index]
		if char < '0' || char > '9' {
			if char < 'a' || char > 'f' {
				return fmt.Errorf("invalid database ID %q", id)
			}
		}
	}
	return nil
}

func encodeWALRecord(snapshot persistedState, payload []byte) ([]byte, error) {
	version := uint16(walVersion)
	if persistedGraphConstraintsPresent(snapshot.AppMetadata) {
		version = constrainedWALVersion
	}
	header, err := encodeWALHeaderVersion(snapshot.DatabaseID, snapshot.CommitID, payload, version)
	if err != nil {
		return nil, err
	}
	record := make([]byte, walHeaderSize+len(payload))
	copy(record, header[:])
	copy(record[walHeaderSize:], payload)
	return record, nil
}

func encodeWALHeader(databaseID string, commitID uint64, payload []byte) ([walHeaderSize]byte, error) {
	return encodeWALHeaderVersion(databaseID, commitID, payload, walVersion)
}

func encodeWALHeaderVersion(databaseID string, commitID uint64, payload []byte, version uint16) ([walHeaderSize]byte, error) {
	if err := validateWALPayloadSize(len(payload)); err != nil {
		return [walHeaderSize]byte{}, err
	}
	return encodeWALHeaderFieldsVersion(databaseID, commitID, uint64(len(payload)), crc32.ChecksumIEEE(payload), version)
}

func encodeWALHeaderFields(databaseID string, commitID uint64, payloadLength uint64, checksum uint32) ([walHeaderSize]byte, error) {
	return encodeWALHeaderFieldsVersion(databaseID, commitID, payloadLength, checksum, walVersion)
}

func encodeWALHeaderFieldsVersion(databaseID string, commitID uint64, payloadLength uint64, checksum uint32, version uint16) ([walHeaderSize]byte, error) {
	var header [walHeaderSize]byte
	err := encodeWALHeaderFieldsIntoVersion(&header, databaseID, commitID, payloadLength, checksum, version)
	return header, err
}

func encodeWALHeaderFieldsInto(header *[walHeaderSize]byte, databaseID string, commitID uint64, payloadLength uint64, checksum uint32) error {
	return encodeWALHeaderFieldsIntoVersion(header, databaseID, commitID, payloadLength, checksum, walVersion)
}

func encodeWALHeaderFieldsIntoVersion(header *[walHeaderSize]byte, databaseID string, commitID uint64, payloadLength uint64, checksum uint32, version uint16) error {
	if err := validateDatabaseID(databaseID); err != nil {
		return err
	}
	if payloadLength > maxWALPayloadBytes {
		return errors.New("WAL frame exceeds size limit")
	}
	copy(header[:8], walMagic[:])
	binary.BigEndian.PutUint16(header[8:10], version)
	binary.BigEndian.PutUint16(header[10:12], walHeaderSize)
	binary.BigEndian.PutUint64(header[12:20], commitID)
	binary.BigEndian.PutUint64(header[20:28], payloadLength)
	binary.BigEndian.PutUint32(header[28:32], checksum)
	copy(header[walDatabaseIDAt:legacyWALHeaderSize], databaseID)
	binary.BigEndian.PutUint32(header[walHeaderChecksumAt:walHeaderSize], crc32.ChecksumIEEE(header[:walHeaderChecksumAt]))
	return nil
}

func validCurrentWALHeader(header []byte) bool {
	return len(header) >= walHeaderSize && string(header[:8]) == string(walMagic[:]) && binary.BigEndian.Uint16(header[8:10]) == walVersion && binary.BigEndian.Uint16(header[10:12]) == walHeaderSize && binary.BigEndian.Uint32(header[walHeaderChecksumAt:walHeaderSize]) == crc32.ChecksumIEEE(header[:walHeaderChecksumAt])
}

func validSupportedWALHeader(header []byte) bool {
	return len(header) >= walHeaderSize && string(header[:8]) == string(walMagic[:]) && (binary.BigEndian.Uint16(header[8:10]) == walVersion || binary.BigEndian.Uint16(header[8:10]) == constrainedWALVersion) && binary.BigEndian.Uint16(header[10:12]) == walHeaderSize && binary.BigEndian.Uint32(header[walHeaderChecksumAt:walHeaderSize]) == crc32.ChecksumIEEE(header[:walHeaderChecksumAt])
}

func validWALHeader(header []byte) bool {
	if len(header) < walHeaderPrefixSize {
		return false
	}
	magic := string(header[:8])
	version := binary.BigEndian.Uint16(header[8:10])
	return validSupportedWALHeader(header) || len(header) >= legacyWALHeaderSize && binary.BigEndian.Uint16(header[10:12]) == legacyWALHeaderSize && (magic == string(binaryWALMagic[:]) && version == binaryWALVersion || magic == string(jsonWALMagic[:]) && version == jsonWALVersion || magic == string(legacyWALMagic[:]) && version == legacyWALVersion)
}

func walHeaderLength(prefix []byte) int {
	if len(prefix) < walHeaderPrefixSize {
		return 0
	}
	magic := string(prefix[:8])
	version := binary.BigEndian.Uint16(prefix[8:10])
	headerSize := binary.BigEndian.Uint16(prefix[10:12])
	if magic == string(walMagic[:]) && (version == walVersion || version == constrainedWALVersion) && headerSize == walHeaderSize {
		return walHeaderSize
	}
	if headerSize == legacyWALHeaderSize && (magic == string(binaryWALMagic[:]) && version == binaryWALVersion || magic == string(jsonWALMagic[:]) && version == jsonWALVersion || magic == string(legacyWALMagic[:]) && version == legacyWALVersion) {
		return legacyWALHeaderSize
	}
	return 0
}

func readWALHeader(input io.Reader, buffer *[walHeaderSize]byte) ([]byte, error) {
	prefix := buffer[:walHeaderPrefixSize]
	if _, err := io.ReadFull(input, prefix); err != nil {
		return nil, err
	}
	headerSize := walHeaderLength(prefix)
	if headerSize == 0 {
		headerSize = legacyWALHeaderSize
	}
	header := buffer[:headerSize]
	if _, err := io.ReadFull(input, header[walHeaderPrefixSize:]); err != nil {
		return nil, err
	}
	return header, nil
}

func isBinaryWALHeader(header []byte) bool {
	return len(header) >= walHeaderPrefixSize && (string(header[:8]) == string(walMagic[:]) && (binary.BigEndian.Uint16(header[8:10]) == walVersion || binary.BigEndian.Uint16(header[8:10]) == constrainedWALVersion) || string(header[:8]) == string(binaryWALMagic[:]) && binary.BigEndian.Uint16(header[8:10]) == binaryWALVersion)
}

func validateWALPayloadSize(size int) error {
	if size > maxWALPayloadBytes {
		return errors.New("WAL frame exceeds size limit")
	}
	return nil
}

func rejectOversizedFile(path string, limit int64) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > limit {
		return fmt.Errorf("%w: file exceeds %d byte size limit", ErrLoadResourceLimit, limit)
	}
	return nil
}

func rewriteWAL(files DatabaseFiles, record []byte) error {
	temp, err := os.CreateTemp(files.Directory, databaseTempPattern(files, "wal"))
	if err != nil {
		return fmt.Errorf("create temp WAL: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := writeFileDurably(temp, record); err != nil {
		return fmt.Errorf("write temp WAL: %w", err)
	}
	if err := os.Rename(tempPath, files.WAL); err != nil {
		return fmt.Errorf("rename temp WAL: %w", err)
	}
	return syncDirectory(files.Directory)
}

func trimTrailingNewline(line []byte) []byte {
	for len(line) > 0 {
		last := line[len(line)-1]
		if last != '\n' && last != '\r' {
			break
		}
		line = line[:len(line)-1]
	}
	return line
}

func CloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
