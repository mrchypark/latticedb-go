package latticedb

import (
	"time"

	"github.com/mrchypark/latticedb-go/internal/engine"
)

type Value = any

type DurabilityMode uint8
type VectorIndexMode uint8
type FTSScoring = engine.FTSScoring
type FTSAnalyzer = engine.FTSAnalyzer

// VectorMetric identifies the distance metric used by vector search and namespaces.
type VectorMetric = engine.VectorMetric

const (
	VectorMetricL2         VectorMetric = engine.VectorMetricL2
	VectorMetricCosine     VectorMetric = engine.VectorMetricCosine
	VectorMetricDotProduct VectorMetric = engine.VectorMetricDotProduct
)

const (
	// FTSScoringFrequency preserves the legacy direct-search term-frequency ranking.
	FTSScoringFrequency FTSScoring = engine.FTSScoringFrequency
	// FTSScoringBM25 opts direct FTSSearch into BM25 ranking.
	FTSScoringBM25 FTSScoring = engine.FTSScoringBM25
	// FTSAnalyzerStandard preserves stored-token direct-search analysis.
	FTSAnalyzerStandard FTSAnalyzer = engine.FTSAnalyzerStandard
	// FTSAnalyzerEnglishPorter opts direct FTSSearch into English Porter analysis.
	FTSAnalyzerEnglishPorter FTSAnalyzer = engine.FTSAnalyzerEnglishPorter
	// FTSAnalyzerCJKBigram opts direct FTSSearch into CJK character-bigram + Latin word analysis.
	FTSAnalyzerCJKBigram FTSAnalyzer = engine.FTSAnalyzerCJKBigram
	// FTSAnalyzerTrigram opts direct FTSSearch into character trigram substring analysis.
	FTSAnalyzerTrigram FTSAnalyzer = engine.FTSAnalyzerTrigram
)

// VectorNamespace identifies one derived vector index and its eligible nodes.
// Namespace definitions are supplied when opening a database and are not
// persisted with the database snapshot.
type VectorNamespace = engine.VectorNamespace

// PersistenceCapabilities reports the persistence primitives implemented by
// this build target. A true value means LatticeDB uses that primitive; it does
// not guarantee physical-media or power-loss durability from the filesystem or
// hardware.
type PersistenceCapabilities struct {
	// FileLocking reports cross-process shared and exclusive database path locks.
	FileLocking bool
	// LinkIdentityProtection reports symbolic-link resolution and detection and
	// rejection of multi-linked regular database files.
	LinkIdentityProtection bool
	// DirectorySync reports directory synchronization after persistence metadata changes.
	DirectorySync bool
	// FullDurability reports whether DurabilityFull has all required persistence primitives on this target.
	FullDurability bool
}

const (
	DurabilityStandard DurabilityMode = iota
	DurabilityFull
)

const (
	// VectorIndexExactOnly is the safe zero-value: no derived index build or memory overhead.
	VectorIndexExactOnly VectorIndexMode = iota
	// VectorIndexHNSWSynchronous builds the approximate index before Open returns.
	VectorIndexHNSWSynchronous
)

type OpenOptions struct {
	Create   bool
	ReadOnly bool
	// CacheSizeMB bounds the optional page-record cache in MiB. Zero disables it.
	// This logical bound excludes the operating system mmap cache and caller copies.
	CacheSizeMB uint32
	// PageSize selects a power of two from 1024 to 65536 for new disk databases.
	// Zero uses the native default. Existing databases must match a nonzero request.
	PageSize        uint32
	EnableVector    bool
	DisableLock     bool
	VectorIndexMode VectorIndexMode
	// VectorM controls the HNSW upper-level degree (2..64). Zero selects 16.
	VectorM          uint16
	VectorDimensions uint16
	VectorNamespaces []VectorNamespace
	// FTSProperties configures complete top-level node-string property postings
	// for this open. Disk databases persist these derived postings.
	// It is separate from manual FTS indexing.
	FTSProperties []string
	Durability    DurabilityMode
	// BackupDirectory stores a full base followed by immutable committed WAL
	// deltas. It requires writable locking. Reopening after an unarchived interval
	// starts an independent base; missing intermediate commits are not invented.
	// An archive failure after page-transaction durability requires recovery.
	BackupDirectory             string
	WALCheckpointThresholdBytes uint64
	// ChangefeedMaxBytes bounds retained automatic change records. Zero uses the
	// smaller of 64 MiB and one eighth of an explicit MaxDatabaseSnapshotBytes;
	// without an explicit snapshot limit it uses 64 MiB.
	ChangefeedMaxBytes uint64
	// MaxDatabaseSnapshotBytes bounds canonical snapshot bytes when nonzero.
	// Zero leaves the page-backed database size unlimited; this is not a RAM limit.
	MaxDatabaseSnapshotBytes uint64
	// RecoveryMaxDecodedBytes bounds all checkpoint and WAL bytes decoded during Open. Zero uses 4 GiB.
	RecoveryMaxDecodedBytes uint64
	// RecoveryMaxFrames bounds all complete WAL frames read during Open. Zero uses 1,000,000.
	RecoveryMaxFrames uint64
	// RecoveryMaxWork bounds all replayed snapshot entries and WAL operations during Open. Zero uses 1,000,000,000.
	RecoveryMaxWork uint64
	// VectorIndexBuildMaxWork bounds HNSW build and replay distance work.
	VectorIndexBuildMaxWork uint64
	// VectorIndexBuildMaxLogicalBytes bounds conservative current+new index metadata, not process RSS.
	VectorIndexBuildMaxLogicalBytes uint64
	// DerivedIndexBuildMaxWork bounds label, edge, adjacency, and FTS index rebuild work during Open.
	DerivedIndexBuildMaxWork uint64
	// DerivedIndexBuildMaxLogicalBytes bounds conservative derived posting metadata, not process RSS.
	DerivedIndexBuildMaxLogicalBytes uint64
	// MaxGenerationLeases bounds concurrent read, snapshot, and export generation pins.
	// Zero leaves admission unbounded.
	MaxGenerationLeases uint64
	// MaxRetainedGenerationLogicalBytes bounds distinct pinned generations by
	// their canonical snapshot bytes, not process RSS. Zero leaves admission unbounded.
	MaxRetainedGenerationLogicalBytes uint64
}

// BackupRestoreOptions selects an archived recovery point. CommitID and Before
// are mutually exclusive; a nil CommitID and zero Before restores the latest.
// Use a pointer to select commit 0.
// Before selects recorded capture time, not historical transaction time.
// A time inside an explicitly recorded backup coverage gap returns an error.
type BackupRestoreOptions struct {
	CommitID                 *uint64
	Before                   time.Time
	MaxDatabaseSnapshotBytes uint64
}

// BackupMetadata identifies an immutable archived recovery point.
type BackupMetadata struct {
	CommitID   uint64
	CapturedAt time.Time
}

type CreateNodeOptions struct {
	Labels     []string
	Properties map[string]Value
}

type CreateEdgeOptions struct {
	Properties map[string]Value
}

type Node struct {
	ID         uint64
	Labels     []string
	Properties map[string]Value
}

type Edge struct {
	ID         uint64
	SourceID   uint64
	TargetID   uint64
	Type       string
	Properties map[string]Value
}

type QueryResult struct {
	Columns []string
	Rows    []map[string]Value
}

// ExportOptions bounds one export's emitted node and edge records and bytes.
// MaxBytes includes all CSV generation files and its manifest. Zero leaves the
// corresponding limit unset.
type ExportOptions struct {
	MaxRecords uint64
	MaxBytes   uint64
}

type QueryOptions struct {
	MaxRows uint64
	// MaxWork bounds logical execution work, including comparisons and mutations.
	MaxWork uint64
	// MaxBytes limits owned query working storage and results, including normalized
	// parameter copies and disk source read/decode storage retained by rows and
	// paths. It does not bound process RSS or committed database size.
	MaxBytes uint64
	// VectorNamespace selects the namespace for every vector comparison in the
	// query. Nil preserves the legacy global vector behavior.
	VectorNamespace *VectorNamespace
	// ApproximateVector opts into the narrow ANN query candidate path. False
	// preserves exact vector query behavior.
	ApproximateVector bool
	// VectorEfSearch controls ANN search breadth when ApproximateVector is true.
	VectorEfSearch uint16
}

type VectorSearchOptions struct {
	K        uint32
	EfSearch uint16
	// Exact disables the approximate index and scans every vector.
	Exact bool
	// MaxWork and MaxBytes bound one direct search request's scalar work and logical scratch/result bytes, not process RSS. Zero MaxWork means no caller-requested work limit; zero MaxBytes uses a 64 MiB logical scratch limit.
	MaxWork  uint64
	MaxBytes uint64
	// Namespace selects an explicitly configured vector namespace. Nil preserves
	// the legacy global vector behavior.
	Namespace *VectorNamespace
	// Metric selects the distance function (L2, Cosine, DotProduct). Zero defaults
	// to Namespace.Metric when Namespace is set, or VectorMetricL2 otherwise.
	Metric VectorMetric
	// AllowedNodeIDs restricts search candidates before top-K selection.
	AllowedNodeIDs []NodeID
	// Filter restricts search candidates via a callback evaluated before top-K selection.
	Filter func(NodeID) bool
}

type FTSSearchOptions struct {
	Limit         uint32
	MaxDistance   uint32
	MinTermLength uint32
	MaxWork       uint64
	MaxBytes      uint64
	// Scoring selects direct FTSSearch ranking. Zero preserves frequency scoring.
	Scoring FTSScoring
	// Analyzer selects direct FTSSearch analysis. Zero preserves stored tokens.
	Analyzer FTSAnalyzer
	// AllowedNodeIDs restricts search candidates before top-K selection.
	AllowedNodeIDs []NodeID
	// Filter restricts search candidates via a callback evaluated before top-K selection.
	Filter func(NodeID) bool
	// MaxQueryTerms prunes high-DF query terms to at most this many rarest terms when > 0.
	MaxQueryTerms uint32
	// MaxTermDFRatio prunes query terms whose corpus DF/N ratio exceeds this threshold when > 0.
	MaxTermDFRatio float32
}

// StreamReadOptions limits records and their logical size. On disk, MaxBytes
// also admits source read/decode scratch while retained results remain live.
// A next record that cannot be admitted sets ByteLimited without advancing its
// sequence. Zero MaxBytes preserves the legacy unbounded byte behavior.
type StreamReadOptions struct {
	Limit    uint
	MaxBytes uint64
}

type StreamReadResult struct {
	Records      []StreamRecord
	LastSequence uint64
	ByteLimited  bool
}

type QueryCacheStats struct {
	Entries uint32
	Hits    uint64
	Misses  uint64
}

// GenerationRetentionStats describes logical immutable-generation pins. The
// byte count is canonical snapshot payload bytes for public read, snapshot, and
// export pins (including the current generation), not process RSS. Internal
// checkpoint and index-maintenance candidates are excluded.
type GenerationRetentionStats struct {
	ActiveLeases         uint64
	ActiveSnapshotLeases uint64
	RetainedGenerations  uint64
	RetainedLogicalBytes uint64
	// OldestLeaseAge is the age of the oldest continuously pinned generation.
	OldestLeaseAge time.Duration
}

// OperationalStats reports database-owned writer wait, transaction, snapshot,
// and immutable-generation retention state. It does not estimate process RSS.
type OperationalStats struct {
	// WriterWaits counts BeginWriteContext calls that had to wait for the writer slot.
	WriterWaits uint64
	// ActiveWriterWaits counts BeginWriteContext callers currently waiting for the writer slot.
	ActiveWriterWaits    uint64
	OldestWriterWaitAge  time.Duration
	ActiveTransactions   uint64
	OldestTransactionAge time.Duration
	// ActiveSnapshots counts snapshot and export generation pins.
	ActiveSnapshots      uint64
	OldestSnapshotAge    time.Duration
	RetainedGenerations  uint64
	RetainedLogicalBytes uint64
}

type VectorIndexStats struct {
	LiveEntries                uint64
	IndexEntries               uint64
	Tombstones                 uint64
	TombstoneBytes             uint64
	TombstoneBytesUntilRebuild uint64
	MutationDebt               uint64
	RebuildThreshold           uint64
	DebtUntilRebuild           uint64
	EstimatedBuildLogicalBytes uint64
	ExactFallbacks             uint64
	Rebuilds                   uint64
	RebuildNanoseconds         uint64
}

type VectorSearchResult = engine.VectorSearchResult
type FTSSearchResult = engine.FTSSearchResult
type StreamRecord = engine.StreamRecord
