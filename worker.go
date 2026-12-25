package latticedb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// ChangefeedOnTrimmed controls behavior when a consumer's stored offset falls
// behind the stream's trimmed sequence.
type ChangefeedOnTrimmed uint8

const (
	ChangefeedOnTrimmedError ChangefeedOnTrimmed = iota
	ChangefeedOnTrimmedReset
)

// ChangefeedWorkerOptions configures a reactive ChangefeedWorker that consumes
// stream records and commits handler mutations + consumer offset atomically.
type ChangefeedWorkerOptions struct {
	Stream           string
	Consumer         string
	BatchLimit       uint
	MaxBytes         uint64
	Kinds            []string
	IgnoreProperties []string
	OnTrimmed        ChangefeedOnTrimmed
	PollInterval     time.Duration
	Handler          func(ctx context.Context, tx *Tx, records []StreamRecord) error
}

// ChangefeedWorker processes stream events transactionally with feedback-loop
// protection via IgnoreProperties.
type ChangefeedWorker struct {
	db   *DB
	opts ChangefeedWorkerOptions
}

// NewChangefeedWorker creates a reactive stream worker bound to db.
func (db *DB) NewChangefeedWorker(opts ChangefeedWorkerOptions) (*ChangefeedWorker, error) {
	if db == nil {
		return nil, wrapError(ErrDatabaseClosed)
	}
	if opts.Stream == "" {
		return nil, fmt.Errorf("%w: worker stream name must not be empty", ErrInvalidArgument)
	}
	if opts.Consumer == "" {
		return nil, fmt.Errorf("%w: worker consumer name must not be empty", ErrInvalidArgument)
	}
	if opts.Handler == nil {
		return nil, fmt.Errorf("%w: worker handler must not be nil", ErrInvalidArgument)
	}
	if opts.BatchLimit == 0 {
		opts.BatchLimit = 100
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 100 * time.Millisecond
	}
	return &ChangefeedWorker{db: db, opts: opts}, nil
}

// Step reads up to BatchLimit new records after the consumer's stored offset,
// filters by Kinds/IgnoreProperties, and executes Handler + SetStreamOffset
// atomically in a single write transaction.
func (w *ChangefeedWorker) Step(ctx context.Context) (int, error) {
	matched, _, err := w.stepDetailed(ctx)
	return matched, err
}

func (w *ChangefeedWorker) stepDetailed(ctx context.Context) (matchedCount, rawCount int, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	offset, found, err := w.db.GetStreamOffset(w.opts.Stream, w.opts.Consumer)
	if err != nil {
		return 0, 0, err
	}
	if !found {
		offset = 0
	}

	var records []StreamRecord
	if w.opts.MaxBytes > 0 {
		// Non-blocking peek first so ReadStreamContext never blocks on empty stream.
		peek, err := w.db.ReadStream(w.opts.Stream, offset, 1, 0)
		if err != nil {
			return 0, 0, err
		}
		if len(peek) == 0 {
			return 0, 0, nil
		}
		readRes, err := w.db.ReadStreamContext(ctx, w.opts.Stream, offset, StreamReadOptions{
			Limit:    w.opts.BatchLimit,
			MaxBytes: w.opts.MaxBytes,
		})
		if err != nil {
			return 0, 0, err
		}
		records = readRes.Records
	} else {
		records, err = w.db.ReadStream(w.opts.Stream, offset, w.opts.BatchLimit, 0)
		if err != nil {
			return 0, 0, err
		}
	}
	if len(records) == 0 {
		return 0, 0, nil
	}

	// Detect trimmed gap when stored offset fell behind earliest retained sequence.
	if found && offset > 0 && records[0].Sequence > offset+1 {
		if w.opts.OnTrimmed == ChangefeedOnTrimmedError {
			return 0, 0, fmt.Errorf("%w: stream %q trimmed past consumer %q offset %d (earliest available: %d)",
				ErrInvalidArgument, w.opts.Stream, w.opts.Consumer, offset, records[0].Sequence)
		}
		// ChangefeedOnTrimmedReset: proceed from earliest retained record.
	}

	lastSeq := records[len(records)-1].Sequence
	matched := make([]StreamRecord, 0, len(records))
	for _, rec := range records {
		if len(w.opts.Kinds) > 0 && !slices.Contains(w.opts.Kinds, rec.Kind) {
			continue
		}
		if len(w.opts.IgnoreProperties) > 0 && recordOnlyTouchesIgnoredProperties(rec.Payload, w.opts.IgnoreProperties) {
			continue
		}
		matched = append(matched, rec)
	}

	if err := w.db.UpdateContext(ctx, func(tx *Tx) error {
		if len(matched) > 0 {
			if err := w.opts.Handler(ctx, tx, matched); err != nil {
				return err
			}
		}
		return tx.SetStreamOffset(w.opts.Stream, w.opts.Consumer, lastSeq)
	}); err != nil {
		return 0, 0, err
	}
	return len(matched), len(records), nil
}

// Drain repeatedly calls Step until no more records are available or maxBatches
// (when > 0) batches have been processed.
func (w *ChangefeedWorker) Drain(ctx context.Context, maxBatches int) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	total := 0
	for batch := 0; maxBatches <= 0 || batch < maxBatches; batch++ {
		matched, rawRead, err := w.stepDetailed(ctx)
		if err != nil {
			return total, err
		}
		total += matched
		if rawRead == 0 {
			return total, nil
		}
	}
	return total, nil
}

// Run continuously processes stream events until ctx is canceled.
func (w *ChangefeedWorker) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		_, rawRead, err := w.stepDetailed(ctx)
		if err != nil {
			return err
		}
		if rawRead > 0 {
			continue
		}
		timer := time.NewTimer(w.opts.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func recordOnlyTouchesIgnoredProperties(payload any, ignored []string) bool {
	if payload == nil {
		return false
	}
	var obj map[string]any
	switch v := payload.(type) {
	case map[string]any:
		obj = v
	case []byte:
		if len(v) == 0 || json.Unmarshal(v, &obj) != nil {
			return false
		}
	case string:
		if v == "" || json.Unmarshal([]byte(v), &obj) != nil {
			return false
		}
	default:
		return false
	}
	if prop, ok := obj["property"].(string); ok && prop != "" {
		return slices.Contains(ignored, prop)
	}
	if props, ok := obj["properties"].([]any); ok && len(props) > 0 {
		for _, p := range props {
			s, ok := p.(string)
			if !ok || !slices.Contains(ignored, s) {
				return false
			}
		}
		return true
	}
	if propsMap, ok := obj["properties"].(map[string]any); ok && len(propsMap) > 0 {
		for k := range propsMap {
			if !slices.Contains(ignored, k) {
				return false
			}
		}
		return true
	}
	return false
}
