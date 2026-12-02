package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mrchypark/latticedb-go/internal/store"
)

var errPageOutboxGap = errors.New("page archive outbox has missing frames")

// capturePage uses the committed page catalog and outbox as the page backend's
// ancestry proof. It never replays the archive into a native in-memory graph.
func (archive *backupArchive) capturePage(ctx context.Context, now time.Time, graph *store.GraphState, nextNodeID, nextEdgeID, commitID uint64) (BackupMetadata, error) {
	if archive == nil {
		return BackupMetadata{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BackupMetadata{}, err
	}
	if graph == nil || graph.PageBase == nil {
		return BackupMetadata{}, errors.New("page backup requires a page-backed graph")
	}
	page := graph.PageBase
	catalog, err := page.Catalog()
	if err != nil {
		return BackupMetadata{}, err
	}
	if catalog.DatabaseID == "" || catalog.DatabaseID != graph.DatabaseID || catalog.CommitID != commitID {
		return BackupMetadata{}, errors.New("page backup catalog identity mismatch")
	}
	identity := backupSourceHistory{databaseID: catalog.DatabaseID, history: catalog.History}
	currentHistory, err := pageCommitHistory(page, commitID)
	if err != nil {
		return BackupMetadata{}, err
	}
	if currentHistory != catalog.History {
		return BackupMetadata{}, errors.New("page catalog history does not match commit history")
	}
	if archive.headPath == "" {
		metadata, err := archive.publishBase(ctx, now, graph, nextNodeID, nextEdgeID, commitID, identity)
		if err == nil {
			archive.ready = true
		}
		return metadata, err
	}
	if !archive.ready {
		base, _, err := archive.chainFor(backupEntry{path: archive.headPath})
		if err != nil {
			return BackupMetadata{}, err
		}
		if err := validatePageArchiveFile(ctx, base.path, base.metadata, catalog.DatabaseID); err != nil {
			return BackupMetadata{}, fmt.Errorf("backup archive base is invalid: %w", err)
		}
	}
	if commitID < archive.head.CommitID {
		return BackupMetadata{}, fmt.Errorf("backup archive tip %d is ahead of recovered commit %d", archive.head.CommitID, commitID)
	}
	if !archive.hasHeadSourceHistory {
		return BackupMetadata{}, errors.New("backup archive head has no page source history proof")
	}
	archivedSourceHistory, err := pageCommitHistory(page, archive.head.CommitID)
	if err != nil {
		return BackupMetadata{}, err
	}
	if archivedSourceHistory != archive.headSourceHistory {
		return BackupMetadata{}, errors.New("backup archive source ancestry differs from page database")
	}
	if catalog.ArchiveBasePending {
		matched, err := archiveHasMatchingPageBase(ctx, archive, catalog)
		if err != nil {
			return BackupMetadata{}, err
		}
		if matched {
			if err := archive.anchorPageHead(); err != nil {
				return BackupMetadata{}, err
			}
			archive.ready = true
			return archive.head, nil
		}
		if archive.head.CommitID == commitID {
			return BackupMetadata{}, fmt.Errorf("backup archive already contains a different page base for commit %d", commitID)
		}
		// A pending base is not replayable, but commits before it may be. Drain
		// that prefix before publishing the base so a configuration transition
		// cannot hide restore points from an interrupted grouped capture.
		if archive.head.CommitID+1 < commitID {
			priorCommitID := commitID - 1
			priorHistory, err := pageCommitHistory(page, priorCommitID)
			if err != nil {
				return BackupMetadata{}, err
			}
			_, _, err = archive.capturePageOutboxRange(ctx, now, page, catalog.DatabaseID, archive.head.CommitID+1, priorCommitID, archive.headSourceHistory, priorHistory)
			if err != nil {
				return BackupMetadata{}, err
			}
		}
		metadata, err := archive.publishBase(ctx, now, graph, nextNodeID, nextEdgeID, commitID, identity)
		if err == nil {
			archive.ready = true
		}
		return metadata, err
	}
	if commitID == archive.head.CommitID {
		if catalog.History != archive.headSourceHistory {
			return BackupMetadata{}, errors.New("backup archive source ancestry differs at the current commit")
		}
		if err := archive.anchorPageHead(); err != nil {
			return BackupMetadata{}, err
		}
		archive.ready = true
		return archive.head, nil
	}
	complete, metadata, err := archive.capturePageOutboxRange(ctx, now, page, catalog.DatabaseID, archive.head.CommitID+1, commitID, archive.headSourceHistory, catalog.History)
	if err != nil {
		return BackupMetadata{}, err
	}
	if !complete {
		metadata, err = archive.publishBase(ctx, now, graph, nextNodeID, nextEdgeID, commitID, identity)
		if err == nil {
			archive.ready = true
		}
		return metadata, err
	}
	archive.ready = true
	return metadata, nil
}

// capturePageOutboxRange publishes a complete replayable page range. It
// validates the complete range before publishing its first segment. A false
// result means the range has neither frames nor a grouped-outbox certificate,
// which is the legacy/no-backup fallback case.
func (archive *backupArchive) capturePageOutboxRange(ctx context.Context, now time.Time, page *store.PageGraph, databaseID string, first, last uint64, history, want [sha256.Size]byte) (bool, BackupMetadata, error) {
	complete, err := validatePageOutboxRange(ctx, page, first, last, history, want)
	if err != nil || !complete {
		return complete, BackupMetadata{}, err
	}
	var metadata BackupMetadata
	for next := first; ; next++ {
		frame, err := pageOutboxFrame(page, next)
		if err != nil {
			return false, BackupMetadata{}, err
		}
		// validatePageOutboxRange verified this frame from the same read snapshot.
		history = extendPageHistory(history, frame)
		metadata, err = archive.publishPageSegment(ctx, now, next, frame, backupSourceHistory{databaseID: databaseID, history: history})
		if err != nil {
			return false, BackupMetadata{}, err
		}
		if next == last {
			break
		}
	}
	return true, metadata, nil
}

// validatePageOutboxRange proves that every commit after the archived head can
// be published in order. It reads each frame twice at most, so recovery does
// not retain an unbounded backlog in memory before publication.
func validatePageOutboxRange(ctx context.Context, page *store.PageGraph, first, last uint64, history, want [sha256.Size]byte) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var present, missing bool
	for commitID := first; ; commitID++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		frame, err := pageOutboxFrame(page, commitID)
		if err != nil {
			return false, err
		}
		if frame == nil {
			missing = true
		} else {
			present = true
		}
		if commitID == last {
			break
		}
	}
	if !present {
		grouped, err := page.ArchiveOutboxGroupOverlaps(ctx, first, last)
		if err != nil {
			return false, err
		}
		if grouped {
			return false, errPageOutboxGap
		}
		return false, nil
	}
	if missing {
		return false, errPageOutboxGap
	}
	for commitID := first; ; commitID++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		frame, err := pageOutboxFrame(page, commitID)
		if err != nil {
			return false, err
		}
		history = extendPageHistory(history, frame)
		historyAtCommit, err := pageCommitHistory(page, commitID)
		if err != nil {
			return false, err
		}
		if historyAtCommit != history {
			return false, errors.New("page outbox history does not match commit history")
		}
		if commitID == last {
			break
		}
	}
	if history != want {
		return false, errors.New("page archive outbox does not extend the archived ancestry")
	}
	return true, nil
}

func archiveHasMatchingPageBase(ctx context.Context, archive *backupArchive, catalog store.PageCatalog) (bool, error) {
	if archive == nil || archive.headPath == "" || archive.head.CommitID != catalog.CommitID || !archive.hasHeadSourceHistory || archive.headSourceHistory != catalog.History {
		return false, nil
	}
	var entry *backupEntry
	for i := range archive.entries {
		if archive.entries[i].path == archive.headPath {
			entry = &archive.entries[i]
			break
		}
	}
	if entry == nil || entry.segment {
		return false, nil
	}
	file, err := os.Open(archive.headPath)
	if err != nil {
		return false, err
	}
	defer file.Close()
	var header store.CheckpointScanHeader
	limits := store.CheckpointScanLimits{MaxPayloadBytes: uint64(^uint64(0) >> 1), MaxEntries: ^uint64(0)}
	_, _, err = store.ScanCheckpointV5(ctx, file, limits, store.CheckpointScanVisitor{Header: func(value store.CheckpointScanHeader) error {
		header = value
		return nil
	}})
	if err != nil {
		return false, err
	}
	return header.DatabaseID == catalog.DatabaseID && header.CommitID == catalog.CommitID && header.VectorDimensions == catalog.VectorDimensions, nil
}

func validatePageArchiveFile(ctx context.Context, path string, metadata BackupMetadata, databaseID string) error {
	maxInt64 := int64(^uint64(0) >> 1)
	return validateArchiveFileWithLimits(ctx, path, metadata, databaseID, maxInt64, store.CheckpointScanLimits{
		MaxPayloadBytes: uint64(maxInt64),
		MaxEntries:      ^uint64(0),
		MaxRecordBytes:  65 << 20,
	})
}

func pageCommitKey(commitID uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, commitID)
	return key
}

func pageCommitHistory(page *store.PageGraph, commitID uint64) ([sha256.Size]byte, error) {
	var history [sha256.Size]byte
	data, err := page.Tx.Get("commit-history", pageCommitKey(commitID))
	if err != nil {
		return history, err
	}
	if len(data) != len(history) {
		return history, fmt.Errorf("page commit history %d is missing or invalid", commitID)
	}
	copy(history[:], data)
	return history, nil
}

func pageOutboxFrame(page *store.PageGraph, commitID uint64) ([]byte, error) {
	return page.Tx.Get("archive-outbox", pageCommitKey(commitID))
}

func extendPageHistory(previous [sha256.Size]byte, frame []byte) [sha256.Size]byte {
	hash := sha256.New()
	_, _ = hash.Write(previous[:])
	_, _ = hash.Write(frame)
	var history [sha256.Size]byte
	copy(history[:], hash.Sum(nil))
	return history
}

func (archive *backupArchive) publishPageSegment(ctx context.Context, now time.Time, commitID uint64, frame []byte, identity backupSourceHistory) (BackupMetadata, error) {
	if err := ctx.Err(); err != nil {
		return BackupMetadata{}, err
	}
	if uint64(len(frame)) > maxBackupSegmentBytes {
		return BackupMetadata{}, fmt.Errorf("%w: backup WAL segment exceeds size limit", ErrResourceLimit)
	}
	stage, err := os.CreateTemp(archive.directory, ".latticedb-backup-page-range-*")
	if err != nil {
		return BackupMetadata{}, err
	}
	stagePath := stage.Name()
	defer os.Remove(stagePath)
	written, writeErr := (backupContextWriter{ctx: ctx, writer: stage}).Write(frame)
	if writeErr == nil && written != len(frame) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = stage.Sync()
	}
	if closeErr := stage.Close(); writeErr == nil {
		writeErr = closeErr
	}
	if writeErr != nil {
		return BackupMetadata{}, writeErr
	}
	if err := store.ValidateBackupWALSegmentFileContext(ctx, stagePath, identity.databaseID, commitID-1, commitID); err != nil {
		return BackupMetadata{}, fmt.Errorf("backup WAL commit frame is invalid: %w", err)
	}
	captured, err := archive.captureTime(now)
	if err != nil {
		return BackupMetadata{}, err
	}
	metadata := BackupMetadata{CommitID: commitID, CapturedAt: captured}
	entry, err := publishStagedSegment(ctx, archive.directory, stagePath, commitID, metadata, archive.headDigest, identity)
	if err != nil {
		return BackupMetadata{}, err
	}
	archive.last, archive.head, archive.headPath, archive.headDigest = captured, metadata, entry.path, entry.digest
	archive.headSourceHistory, archive.hasHeadSourceHistory = entry.sourceHistory, entry.hasSourceHistory
	return metadata, nil
}

func (archive *backupArchive) anchorPageHead() error {
	if archive.headPath == "" || !archive.hasHeadSourceHistory {
		return errors.New("page backup head has no source history proof")
	}
	path := filepath.Join(archive.directory, backupHeadFile)
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > 64<<10 {
			return errors.New("invalid backup archive head anchor")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var current backupHead
		if err := json.Unmarshal(data, &current); err != nil {
			return errors.New("invalid backup archive head anchor")
		}
		if current.CommitID == archive.head.CommitID && current.Entry == filepath.Base(archive.headPath) && current.Digest == hex.EncodeToString(archive.headDigest[:]) {
			return nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	entry := backupEntry{
		metadata:         archive.head,
		digest:           archive.headDigest,
		sourceHistory:    archive.headSourceHistory,
		hasSourceHistory: true,
		path:             archive.headPath,
	}
	return writeArchiveHead(archive.directory, entry)
}
