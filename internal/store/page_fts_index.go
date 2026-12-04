package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/search"
)

const (
	PageFTSManualStandard = "manual:standard"
	PageFTSManualPorter   = "manual:porter"
	pageFTSPostings       = "fts-postings"
	pageFTSDocuments      = "fts-documents"
	pageFTSStats          = "fts-stats"
	pageFTSReady          = "fts-ready"
	pageFTSTerms          = "fts-terms"
)

// FTSMaintenanceBudget is supplied by the transaction owner so canonical FTS
// writes and derived posting maintenance consume one shared budget.
type FTSMaintenanceBudget interface {
	ChargePageFTS(work, bytes uint64) error
	RemainingPageFTSBytes() uint64
}

type ftsMaintenanceBudgetContextKey struct{}

func WithFTSMaintenanceBudget(ctx context.Context, budget FTSMaintenanceBudget) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ftsMaintenanceBudgetContextKey{}, budget)
}

func FTSMaintenanceBudgetFromContext(ctx context.Context) FTSMaintenanceBudget {
	if ctx == nil {
		return nil
	}
	budget, _ := ctx.Value(ftsMaintenanceBudgetContextKey{}).(FTSMaintenanceBudget)
	return budget
}

func (page *PageGraph) getFTSMaintenanceValue(ctx context.Context, bucket string, key []byte) ([]byte, error) {
	budget := FTSMaintenanceBudgetFromContext(ctx)
	if budget == nil {
		return page.Tx.Get(bucket, key)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	remaining := budget.RemainingPageFTSBytes()
	if remaining == 0 {
		return nil, budget.ChargePageFTS(0, 1)
	}
	data, err := page.Tx.GetBoundedWithCharge(bucket, key, remaining, func(size uint64) error {
		return budget.ChargePageFTS(0, size)
	})
	if errors.Is(err, pagestore.ErrValueTooLarge) {
		if remaining != ^uint64(0) {
			if chargeErr := budget.ChargePageFTS(0, remaining+1); chargeErr != nil {
				return nil, chargeErr
			}
		}
		return nil, ErrLoadResourceLimit
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

// Charge key construction, transaction-owned key/value copies, and record
// staging before constructing the variable-length key or encoding its value.
func chargeFTSWrite(ctx context.Context, index string, suffix, valueBytes uint64) error {
	budget := FTSMaintenanceBudgetFromContext(ctx)
	if budget == nil {
		return nil
	}
	keyBytes := saturatingFTSBytesAdd(uint64(len(index))+2, suffix)
	bytes := saturatingFTSBytesAdd(saturatingFTSBytes(keyBytes, 4), saturatingFTSBytes(valueBytes, 2))
	return budget.ChargePageFTS(1, saturatingFTSBytesAdd(bytes, 64))
}

func chargeFTSReadKey(ctx context.Context, index string, suffix uint64) error {
	budget := FTSMaintenanceBudgetFromContext(ctx)
	if budget == nil {
		return nil
	}
	return budget.ChargePageFTS(1, saturatingFTSBytes(saturatingFTSBytesAdd(uint64(len(index))+2, suffix), 3))
}

// PageFTSPosting is one term/document frequency from a persistent FTS index.
type PageFTSPosting struct{ DocumentID, Frequency, Length uint64 }

// PageFTSStats describes the live documents in one page-backed FTS index.
type PageFTSStats struct{ Documents, TotalLength uint64 }

func (page *PageGraph) FTSIndexTokenLimit() uint64 { return page.recordLimit() }

func pageFTSIndexPrefix(index string) []byte {
	return append([]byte{byte(len(index) >> 8), byte(len(index))}, index...)
}
func pageFTSTermPrefix(index, term string) []byte {
	prefix := pageFTSIndexPrefix(index)
	digest := sha256.Sum256([]byte(term))
	return append(prefix, digest[:]...)
}
func pageFTSPostingKey(index, term string, id uint64) []byte {
	return append(pageFTSTermPrefix(index, term), pageID(id)...)
}
func pageFTSDocumentKey(index string, id uint64) []byte {
	return append(pageFTSIndexPrefix(index), pageID(id)...)
}

func (page *PageGraph) FTSIndexReady(index string) (bool, error) {
	return page.FTSIndexReadyContext(context.Background(), index)
}

func (page *PageGraph) FTSIndexReadyContext(ctx context.Context, index string) (bool, error) {
	if err := chargeFTSReadKey(ctx, index, 0); err != nil {
		return false, err
	}
	data, err := page.Tx.GetBounded(pageFTSReady, pageFTSIndexPrefix(index), 1)
	if err != nil {
		if errors.Is(err, pagestore.ErrValueTooLarge) {
			return false, errors.New("invalid FTS index readiness marker")
		}
		return false, err
	}
	if data == nil {
		return false, nil
	}
	if len(data) == 1 && data[0] == 1 {
		return false, nil
	} // old term-key layout; rebuild lazily.
	if len(data) != 1 || data[0] != 2 {
		return false, errors.New("invalid FTS index readiness marker")
	}
	return true, nil
}

func (page *PageGraph) SetFTSIndexReady(index string, ready bool) error {
	return page.SetFTSIndexReadyContext(context.Background(), index, ready)
}

func (page *PageGraph) SetFTSIndexReadyContext(ctx context.Context, index string, ready bool) error {
	if err := chargeFTSWrite(ctx, index, 0, 1); err != nil {
		return err
	}
	key := pageFTSIndexPrefix(index)
	if !ready {
		return page.Tx.Delete(pageFTSReady, key)
	}
	return page.Tx.Put(pageFTSReady, key, []byte{2})
}

// InvalidateFTSIndexNamespace makes indexes under prefix unavailable unless
// their physical names are explicitly retained by the active configuration.
func (page *PageGraph) InvalidateFTSIndexNamespace(ctx context.Context, prefix string, retain map[string]struct{}) error {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := FTSMaintenanceBudgetFromContext(ctx)
	admit := func(size uint64) error {
		if budget == nil {
			return nil
		}
		// Owned key, cursor resume key, and decoded index name are temporary
		// storage. Charge every visited key, including retained namespaces.
		return budget.ChargePageFTS(1, saturatingFTSBytes(size, 3))
	}
	return page.Tx.ScanKeysWithCharge(ctx, pageFTSReady, nil, nil, 65537, admit, func(key []byte) error {
		if len(key) < 2 {
			return errors.New("invalid FTS index readiness key")
		}
		n := int(binary.BigEndian.Uint16(key[:2]))
		if len(key) != n+2 {
			return errors.New("invalid FTS index readiness key")
		}
		name := string(key[2:])
		if !strings.HasPrefix(name, prefix) {
			return nil
		}
		if _, ok := retain[name]; ok {
			return nil
		}
		if budget != nil {
			if err := budget.ChargePageFTS(0, saturatingFTSBytesAdd(uint64(len(key)), 64)); err != nil {
				return err
			}
		}
		return page.Tx.Delete(pageFTSReady, key)
	})
}

// FTSIndexNamespacePresent reports whether a ready index exists under prefix.
// Open uses it to avoid a write transaction when no stale configured-property
// index needs cleanup.
func (page *PageGraph) FTSIndexNamespacePresent(ctx context.Context, prefix string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	present := false
	budget := FTSMaintenanceBudgetFromContext(ctx)
	admit := func(size uint64) error {
		if budget == nil {
			return nil
		}
		return budget.ChargePageFTS(1, saturatingFTSBytes(size, 3))
	}
	err := page.Tx.ScanKeysWithCharge(ctx, pageFTSReady, nil, nil, 65537, admit, func(key []byte) error {
		if len(key) < 2 {
			return errors.New("invalid FTS index readiness key")
		}
		n := int(binary.BigEndian.Uint16(key[:2]))
		if len(key) != n+2 {
			return errors.New("invalid FTS index readiness key")
		}
		if strings.HasPrefix(string(key[2:]), prefix) {
			present = true
			return io.EOF
		}
		return nil
	})
	return present, err
}

func (page *PageGraph) FTSIndexStats(index string) (PageFTSStats, error) {
	return page.ftsIndexStatsContext(context.Background(), index)
}

func (page *PageGraph) ftsIndexStatsContext(ctx context.Context, index string) (PageFTSStats, error) {
	var stats PageFTSStats
	if err := chargeFTSReadKey(ctx, index, 0); err != nil {
		return stats, err
	}
	data, err := page.getFTSMaintenanceValue(ctx, pageFTSStats, pageFTSIndexPrefix(index))
	if err != nil || data == nil {
		return stats, err
	}
	d, err := decodePageRecord(data, 10, 64)
	if err != nil {
		return stats, err
	}
	stats = PageFTSStats{Documents: d.u(), TotalLength: d.u()}
	return stats, d.finish()
}

// FTSTermDocumentCount returns the number of documents in the named page FTS
// index that contain the given term. A missing term reports zero documents.
func (page *PageGraph) FTSTermDocumentCount(index, term string) (uint64, error) {
	key := pageFTSTermPrefix(index, term)
	data, err := page.Tx.GetBounded(pageFTSTerms, key, 26+uint64(len(term)))
	if err != nil || data == nil {
		return 0, err
	}
	d, err := decodePageRecord(data, 12, 26+2*uint64(len(term)))
	if err != nil {
		return 0, err
	}
	storedTerm := d.str()
	count := d.u()
	if err := d.finish(); err != nil {
		return 0, err
	}
	if storedTerm != term {
		return 0, errors.New("FTS term document count mismatch")
	}
	if count == 0 {
		return 0, errors.New("invalid FTS term document count")
	}
	return count, nil
}

func (page *PageGraph) ftsDocumentTerms(index string, id uint64) (map[string]uint64, uint64, error) {
	data, err := page.Tx.Get(pageFTSDocuments, pageFTSDocumentKey(index, id))
	if err != nil || data == nil {
		return nil, 0, err
	}
	d, err := decodePageRecord(data, 9, page.recordLimit())
	if err != nil {
		return nil, 0, err
	}
	length, n := d.u(), d.u()
	if n > uint64(page.recordLimit()/2) {
		return nil, 0, ErrLoadResourceLimit
	}
	terms := make(map[string]uint64, int(n))
	for i := uint64(0); i < n; i++ {
		term, frequency := d.str(), d.u()
		if term == "" || frequency == 0 {
			return nil, 0, errors.New("invalid FTS document term")
		}
		if _, exists := terms[term]; exists {
			return nil, 0, errors.New("duplicate FTS document term")
		}
		terms[term] = frequency
	}
	return terms, length, d.finish()
}

func (page *PageGraph) ftsDocumentTermsWithBudget(ctx context.Context, index string, id uint64, budget FTSMaintenanceBudget) (map[string]uint64, uint64, error) {
	if err := chargeFTSReadKey(ctx, index, 8); err != nil {
		return nil, 0, err
	}
	data, err := page.getFTSMaintenanceValue(ctx, pageFTSDocuments, pageFTSDocumentKey(index, id))
	if err != nil || data == nil {
		return nil, 0, err
	}
	if len(data) < 8 {
		return nil, 0, errors.New("invalid FTS document record")
	}
	// Read the encoded term count without allocating. Charge map/slice and
	// decode work before the decoder creates strings or the map.
	if len(data) <= 6 {
		return nil, 0, errors.New("invalid FTS document record")
	}
	_, n1 := binary.Uvarint(data[6:])
	if n1 <= 0 || 6+n1 >= len(data) {
		return nil, 0, errors.New("invalid FTS document length")
	}
	count, n2 := binary.Uvarint(data[6+n1:])
	if n2 <= 0 || count > uint64(page.recordLimit()/2) {
		return nil, 0, ErrLoadResourceLimit
	}
	mapBytes := saturatingFTSBytes(count, 64)
	// The decoder uses a temporary byte buffer and owns term strings while
	// the encoded value remains live. Admit both extra payload copies.
	decodeBytes := saturatingFTSBytesAdd(mapBytes, saturatingFTSBytes(uint64(len(data)), 2))
	if err := budget.ChargePageFTS(count, decodeBytes); err != nil {
		return nil, 0, err
	}
	d, err := decodePageRecord(data, 9, page.recordLimit())
	if err != nil {
		return nil, 0, err
	}
	length, n := d.u(), d.u()
	if n != count {
		return nil, 0, errors.New("invalid FTS document term count")
	}
	terms := make(map[string]uint64, int(n))
	for i := uint64(0); i < n; i++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		term, frequency := d.str(), d.u()
		if d.err != nil {
			return nil, 0, d.err
		}
		if term == "" || frequency == 0 {
			return nil, 0, errors.New("invalid FTS document term")
		}
		if _, exists := terms[term]; exists {
			return nil, 0, errors.New("duplicate FTS document term")
		}
		terms[term] = frequency
	}
	return terms, length, d.finish()
}

func saturatingFTSBytes(count, per uint64) uint64 {
	if per != 0 && count > ^uint64(0)/per {
		return ^uint64(0)
	}
	return count * per
}
func saturatingFTSBytesAdd(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}

// ReplaceFTSDocument updates one document's postings and aggregate statistics
// in the caller's page transaction. The transaction must roll back on error.
func (page *PageGraph) ReplaceFTSDocument(ctx context.Context, index string, id uint64, tokens []string) error {
	return page.replaceFTSDocument(ctx, index, id, tokens, false)
}

func (page *PageGraph) DeleteFTSDocument(ctx context.Context, index string, id uint64) error {
	return page.replaceFTSDocument(ctx, index, id, nil, true)
}

func (page *PageGraph) replaceFTSDocument(ctx context.Context, index string, id uint64, tokens []string, remove bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if index == "" || len(index) > 65535 {
		return errors.New("invalid FTS index name")
	}
	budget := FTSMaintenanceBudgetFromContext(ctx)
	var oldTerms map[string]uint64
	var oldLength uint64
	var err error
	if budget != nil {
		oldTerms, oldLength, err = page.ftsDocumentTermsWithBudget(ctx, index, id, budget)
	} else {
		oldTerms, oldLength, err = page.ftsDocumentTerms(index, id)
	}
	if err != nil {
		return err
	}
	if budget != nil && !remove {
		var tokenBytes uint64
		for _, token := range tokens {
			tokenBytes = saturatingFTSBytesAdd(tokenBytes, uint64(len(token))+64)
		}
		if err := budget.ChargePageFTS(uint64(len(tokens)), tokenBytes); err != nil {
			return err
		}
	}
	stats, err := page.ftsIndexStatsContext(ctx, index)
	if err != nil {
		return err
	}
	if stats.TotalLength < oldLength {
		return errors.New("invalid FTS aggregate length")
	}
	if budget != nil {
		if err := budget.ChargePageFTS(uint64(len(tokens)), saturatingFTSBytes(uint64(len(tokens)), 64)); err != nil {
			return err
		}
	}
	newTerms := make(map[string]uint64, len(tokens))
	for _, token := range tokens {
		if token != "" {
			newTerms[token]++
		}
	}
	for term, frequency := range newTerms {
		if err := ctx.Err(); err != nil {
			return err
		}
		if budget != nil {
			if err := budget.ChargePageFTS(1, uint64(len(term))+64); err != nil {
				return err
			}
		}
		if oldTerms == nil || oldTerms[term] == 0 {
			if err := page.changeFTSTermDocuments(ctx, index, term, 1); err != nil {
				return err
			}
		}
		if err := chargeFTSWrite(ctx, index, 40, 26); err != nil {
			return err
		}
		value, err := encodePageRecord(11, func(e *binaryEncoder) { e.u(frequency); e.u(uint64(len(tokens))) })
		if err != nil {
			return err
		}
		if err := page.Tx.Put(pageFTSPostings, pageFTSPostingKey(index, term, id), value); err != nil {
			return err
		}
	}
	for term := range oldTerms {
		if err := ctx.Err(); err != nil {
			return err
		}
		if newTerms[term] == 0 {
			if budget != nil {
				if err := budget.ChargePageFTS(1, uint64(len(term))+32); err != nil {
					return err
				}
			}
			if err := chargeFTSWrite(ctx, index, 40, 0); err != nil {
				return err
			}
			if err := page.Tx.Delete(pageFTSPostings, pageFTSPostingKey(index, term, id)); err != nil {
				return err
			}
			if err := page.changeFTSTermDocuments(ctx, index, term, -1); err != nil {
				return err
			}
		}
	}
	if oldTerms == nil && !remove {
		stats.Documents++
	}
	if oldTerms != nil && remove {
		if stats.Documents == 0 {
			return errors.New("invalid FTS document count")
		}
		stats.Documents--
	}
	stats.TotalLength = stats.TotalLength - oldLength + uint64(len(tokens))
	if remove {
		if err := chargeFTSWrite(ctx, index, 8, 0); err != nil {
			return err
		}
		if err := page.Tx.Delete(pageFTSDocuments, pageFTSDocumentKey(index, id)); err != nil {
			return err
		}
	} else {
		valueBytes := uint64(26) // Header and two maximum-width counters.
		for term := range newTerms {
			valueBytes = saturatingFTSBytesAdd(valueBytes, uint64(len(term))+20)
		}
		if err := chargeFTSWrite(ctx, index, 8, valueBytes); err != nil {
			return err
		}
		terms := make([]string, 0, len(newTerms))
		for term := range newTerms {
			terms = append(terms, term)
		}
		slices.Sort(terms)
		data, err := encodePageRecord(9, func(e *binaryEncoder) {
			e.u(uint64(len(tokens)))
			e.u(uint64(len(terms)))
			for _, term := range terms {
				e.str(term)
				e.u(newTerms[term])
			}
		})
		if err != nil {
			return err
		}
		if uint64(len(data)) > page.recordLimit() {
			return ErrLoadResourceLimit
		}
		if err := page.Tx.Put(pageFTSDocuments, pageFTSDocumentKey(index, id), data); err != nil {
			return err
		}
	}
	if err := chargeFTSWrite(ctx, index, 0, 26); err != nil {
		return err
	}
	statsData, err := encodePageRecord(10, func(e *binaryEncoder) { e.u(stats.Documents); e.u(stats.TotalLength) })
	if err != nil {
		return err
	}
	return page.Tx.Put(pageFTSStats, pageFTSIndexPrefix(index), statsData)
}

func (page *PageGraph) VisitFTSPostings(ctx context.Context, index, term string, visit func(PageFTSPosting) error) error {
	prefix := pageFTSTermPrefix(index, term)
	keyBytes := uint64(len(prefix) + 8)
	budget := pageReadBudgetFromContext(ctx)
	if budget != nil {
		// Scan retains its previous seek key while it copies the next posting.
		scratch := 2*keyBytes + 64
		if err := budget.ReservePageRead(0, scratch); err != nil {
			return err
		}
		defer budget.ReleasePageRead(scratch)
	}
	return page.Tx.ScanBounded(ctx, pageFTSPostings, prefix, pagePrefixEnd(prefix), keyBytes+64, func(key, value []byte) error {
		if budget != nil {
			if err := budget.ReservePageRead(1, 0); err != nil {
				return err
			}
		}
		if len(key) != len(prefix)+8 {
			return errors.New("invalid FTS posting key")
		}
		d, err := decodePageRecord(value, 11, 64)
		if err != nil {
			return err
		}
		frequency, length := d.u(), d.u()
		if err := d.finish(); err != nil {
			return err
		}
		if frequency == 0 {
			return errors.New("invalid FTS posting frequency")
		}
		return visit(PageFTSPosting{binary.BigEndian.Uint64(key[len(prefix):]), frequency, length})
	})
}

func (page *PageGraph) VisitFTSVocabulary(ctx context.Context, index string, visit func(string) error) error {
	return page.VisitFTSVocabularyWithLimit(ctx, index, page.recordLimit(), visit)
}

// VisitFTSVocabularyWithLimit checks encoded term size before allocating its string.
func (page *PageGraph) VisitFTSVocabularyWithLimit(ctx context.Context, index string, maxTermBytes uint64, visit func(string) error) error {
	prefix := pageFTSIndexPrefix(index)
	// Bound the raw key/value copy by the caller's remaining term budget plus
	// fixed hash-key and wire-format overhead. The visitor still checks the
	// encoded term length before decoding it into an allocated string.
	termBudget := maxTermBytes
	overhead := uint64(len(prefix) + sha256.Size + 6 + 20)
	if termBudget > ^uint64(0)-overhead {
		maxTermBytes = ^uint64(0)
	} else {
		maxTermBytes = termBudget + overhead
	}
	visitValue := func(key, value []byte, scope *pageReadScope) error {
		if len(key) != len(prefix)+sha256.Size {
			return errors.New("invalid FTS vocabulary key")
		}
		if len(value) < 7 {
			return errors.New("invalid FTS vocabulary value")
		}
		termLength, n := binary.Uvarint(value[6:])
		if n <= 0 || termLength == 0 || termLength > uint64(len(value)-6-n) {
			return errors.New("invalid FTS vocabulary term length")
		}
		if termLength > termBudget {
			return ErrLoadResourceLimit
		}
		decodeLimit := page.recordLimit()
		if decodeLimit <= ^uint64(0)-64 {
			decodeLimit += 64
		}
		d, err := decodePageRecord(value, 12, decodeLimit)
		if err != nil {
			return err
		}
		if scope != nil {
			d.admitAllocation = func(bytes uint64) error { return scope.reserve(0, bytes) }
		}
		term := d.str()
		count := d.u()
		if err := d.finish(); err != nil {
			return err
		}
		if count == 0 {
			return errors.New("invalid FTS term document count")
		}
		digest := sha256.Sum256([]byte(term))
		if uint64(len(term)) != termLength || !bytes.Equal(digest[:], key[len(prefix):]) {
			return errors.New("FTS vocabulary hash mismatch")
		}
		return visit(term)
	}
	var err error
	if budget := pageReadBudgetFromContext(ctx); budget != nil {
		err = page.Tx.ScanKeysWithCharge(ctx, pageFTSTerms, prefix, pagePrefixEnd(prefix), uint64(len(prefix)+sha256.Size), func(size uint64) error {
			return budget.ReservePageRead(1, 2*size)
		}, func(key []byte) error {
			defer budget.ReleasePageRead(uint64(2 * len(key)))
			scope := &pageReadScope{budget: budget}
			defer func() { budget.ReleasePageRead(scope.held) }()
			value, err := page.Tx.GetBoundedWithCharge(pageFTSTerms, key, maxTermBytes, func(size uint64) error { return scope.reserve(size, size) })
			if err != nil {
				return err
			}
			return visitValue(key, value, scope)
		})
	} else {
		err = page.Tx.ScanBounded(ctx, pageFTSTerms, prefix, pagePrefixEnd(prefix), maxTermBytes, func(key, value []byte) error { return visitValue(key, value, nil) })
	}
	if errors.Is(err, pagestore.ErrValueTooLarge) {
		return ErrLoadResourceLimit
	}
	return err
}

// DropFTSIndex removes persistent records without reading their payloads.
func (page *PageGraph) DropFTSIndex(ctx context.Context, index string) error {
	return page.DropFTSIndexWithCharge(ctx, index, nil)
}

// DropFTSIndexWithCharge admits key scratch and deletion staging before each
// key is copied. The transaction owner rolls back on any failure.
func (page *PageGraph) DropFTSIndexWithCharge(ctx context.Context, index string, charge func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	budget := FTSMaintenanceBudgetFromContext(ctx)
	if budget != nil {
		if err := budget.ChargePageFTS(0, saturatingFTSBytes(saturatingFTSBytesAdd(uint64(len(index)), 2), 4)); err != nil {
			return err
		}
	}
	prefix := pageFTSIndexPrefix(index)
	end := pagePrefixEnd(prefix)
	admitKey := func(size uint64) error {
		if charge != nil {
			if err := charge(); err != nil {
				return err
			}
		}
		if budget != nil {
			work := uint64(0)
			if charge == nil {
				work = 1
			}
			return budget.ChargePageFTS(work, saturatingFTSBytesAdd(saturatingFTSBytes(size, 2), 64))
		}
		return nil
	}
	for _, bucket := range []string{pageFTSPostings, pageFTSDocuments, pageFTSTerms, pageFTSStats, pageFTSReady} {
		if err := page.Tx.ScanKeysWithCharge(ctx, bucket, prefix, end, ^uint64(0), admitKey, func(key []byte) error {
			return page.Tx.Delete(bucket, key)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (page *PageGraph) changeFTSTermDocuments(ctx context.Context, index, term string, delta int64) error {
	if err := chargeFTSReadKey(ctx, index, 32); err != nil {
		return err
	}
	key := pageFTSTermPrefix(index, term)
	data, err := page.getFTSMaintenanceValue(ctx, pageFTSTerms, key)
	if err != nil {
		return err
	}
	var count uint64
	if data != nil {
		d, err := decodePageRecord(data, 12, page.recordLimit())
		if err != nil {
			return err
		}
		if budget := FTSMaintenanceBudgetFromContext(ctx); budget != nil {
			d.admitAllocation = func(bytes uint64) error { return budget.ChargePageFTS(0, saturatingFTSBytes(bytes, 2)) }
		}
		storedTerm := d.str()
		count = d.u()
		if err = d.finish(); err != nil {
			return err
		}
		if storedTerm != term {
			return errors.New("FTS vocabulary hash collision")
		}
	}
	if delta < 0 {
		if count < uint64(-delta) {
			return errors.New("invalid FTS term document count")
		}
		count -= uint64(-delta)
	} else {
		if uint64(delta) > ^uint64(0)-count {
			return errors.New("FTS term document count overflow")
		}
		count += uint64(delta)
	}
	if count == 0 {
		if err := chargeFTSWrite(ctx, index, 32, 0); err != nil {
			return err
		}
		return page.Tx.Delete(pageFTSTerms, key)
	}
	if err := chargeFTSWrite(ctx, index, 32, uint64(len(term))+26); err != nil {
		return err
	}
	encoded, err := encodePageRecord(12, func(e *binaryEncoder) { e.str(term); e.u(count) })
	if err != nil {
		return err
	}
	return page.Tx.Put(pageFTSTerms, key, encoded)
}

// RebuildManualFTSIndexes explicitly reconstructs the standard and Porter
// postings from legacy FTS records, then marks both indexes complete.
func (page *PageGraph) RebuildManualFTSIndexes(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for _, name := range []string{PageFTSManualStandard, PageFTSManualPorter} {
		if err := page.DropFTSIndex(ctx, name); err != nil {
			return err
		}
	}
	err := page.Tx.Scan(ctx, "fts", nil, nil, func(key, value []byte) error {
		if len(key) != 8 {
			return errors.New("invalid FTS page key")
		}
		id := binary.BigEndian.Uint64(key)
		record, err := page.decodeFTS(id, value)
		if err != nil {
			return err
		}
		if err := page.ReplaceFTSDocument(ctx, PageFTSManualStandard, id, record.Tokens); err != nil {
			return err
		}
		tokens, err := search.AnalyzeEnglishPorterContextWithLimit(ctx, record.Text, page.recordLimit())
		if err != nil {
			return err
		}
		return page.ReplaceFTSDocument(ctx, PageFTSManualPorter, id, tokens)
	})
	if err != nil {
		return err
	}
	for _, name := range []string{PageFTSManualStandard, PageFTSManualPorter} {
		if err := page.SetFTSIndexReadyContext(ctx, name, true); err != nil {
			return err
		}
	}
	return nil
}

func (stats PageFTSStats) AverageLength() float64 {
	if stats.Documents == 0 {
		return 0
	}
	return float64(stats.TotalLength) / float64(stats.Documents)
}
