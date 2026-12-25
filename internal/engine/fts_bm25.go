package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/search"
	"github.com/mrchypark/latticedb-go/internal/store"
)

// FTSScoring selects direct FTSSearch ranking. Frequency preserves the legacy
// term-frequency score; BM25 is an explicit opt-in.
type FTSScoring uint8

const (
	FTSScoringFrequency FTSScoring = iota
	FTSScoringBM25
)

// FTSAnalyzer selects direct FTSSearch analysis. Standard preserves the
// stored-token behavior; EnglishPorter uses maintained Porter postings.
type FTSAnalyzer uint8

const (
	FTSAnalyzerStandard FTSAnalyzer = iota
	FTSAnalyzerEnglishPorter
	FTSAnalyzerCJKBigram
	FTSAnalyzerTrigram
)

const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

func validateFTSSearchScoring(opts FTSSearchOptions) error {
	if opts.Scoring != FTSScoringFrequency && opts.Scoring != FTSScoringBM25 {
		return fmt.Errorf("%w: invalid FTS scoring mode", ErrInvalidArgument)
	}
	switch opts.Analyzer {
	case FTSAnalyzerStandard, FTSAnalyzerEnglishPorter, FTSAnalyzerCJKBigram, FTSAnalyzerTrigram:
	default:
		return fmt.Errorf("%w: invalid FTS analyzer", ErrInvalidArgument)
	}
	if opts.MaxTermDFRatio < 0 || opts.MaxTermDFRatio > 1 {
		return fmt.Errorf("%w: MaxTermDFRatio must be in [0, 1]", ErrInvalidArgument)
	}
	return nil
}

// pruneQueryTermsByDF drops ubiquitous terms exceeding MaxTermDFRatio and keeps
// at most MaxQueryTerms rarest (lowest-DF) terms with deterministic tie-breaking.
func pruneQueryTermsByDF(terms []string, df []uint64, docCount uint64, opts FTSSearchOptions) ([]string, []uint64) {
	if len(terms) == 0 || (opts.MaxQueryTerms == 0 && opts.MaxTermDFRatio == 0) {
		return terms, df
	}
	type rankedTerm struct {
		idx  int
		term string
		df   uint64
	}
	candidates := make([]rankedTerm, 0, len(terms))
	for i, term := range terms {
		termDF := uint64(0)
		if i < len(df) {
			termDF = df[i]
		}
		if opts.MaxTermDFRatio > 0 && docCount > 0 {
			ratio := float32(termDF) / float32(docCount)
			if ratio > opts.MaxTermDFRatio {
				continue
			}
		}
		candidates = append(candidates, rankedTerm{idx: i, term: term, df: termDF})
	}
	if opts.MaxQueryTerms > 0 && uint32(len(candidates)) > opts.MaxQueryTerms {
		slices.SortFunc(candidates, func(a, b rankedTerm) int {
			if c := cmp.Compare(a.df, b.df); c != 0 {
				return c
			}
			return cmp.Compare(a.idx, b.idx)
		})
		candidates = candidates[:opts.MaxQueryTerms]
		slices.SortFunc(candidates, func(a, b rankedTerm) int {
			return cmp.Compare(a.idx, b.idx)
		})
	}
	outTerms := make([]string, len(candidates))
	outDF := make([]uint64, len(candidates))
	for i, c := range candidates {
		outTerms[i] = c.term
		outDF[i] = c.df
	}
	return outTerms, outDF
}

func (db *DB) ftsSearchBM25Context(ctx context.Context, query string, opts FTSSearchOptions) ([]FTSSearchResult, error) {
	// Unready legacy indexes and non-page stores use the bounded corpus path.
	limit := uint64(opts.Limit)
	if limit == 0 {
		limit = 10
	}
	budget, err := newDirectSearchBudget(ctx, opts.MaxWork, opts.MaxBytes, uint32(limit))
	if err != nil {
		return nil, err
	}
	var results []FTSSearchResult
	err = db.View(func(tx *Tx) error {
		var err error
		results, err = db.ftsSearchGraph(ctx, tx.graph, query, opts, budget)
		return err
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// ftsSearchGraph searches one caller-pinned graph with the page index and the
// canonical FTS records so both read the same snapshot.
func (db *DB) ftsSearchGraph(ctx context.Context, graph *store.GraphState, query string, opts FTSSearchOptions, budget *directSearchBudget) ([]FTSSearchResult, error) {
	if err := budget.add(uint64(len(query))); err != nil {
		return nil, err
	}
	indexedResults, indexed, err := db.pageIndexedFTSSearch(store.WithPageReadBudget(ctx, budget), graph, query, opts, budget)
	if err != nil {
		return nil, err
	}
	if indexed {
		return indexedResults, nil
	}
	terms, termBytes, err := ftsAnalyzeQuery(ctx, query, opts.Analyzer, budget)
	if err != nil {
		return nil, err
	}
	defer budget.releaseBytes(termBytes)
	if opts.Scoring == FTSScoringBM25 {
		terms, err = uniqueFTSTerms(terms, budget)
		if err != nil {
			return nil, err
		}
	}
	if len(terms) == 0 {
		return []FTSSearchResult{}, nil
	}
	termStateBytes := saturatingMul(uint64(len(terms)), 24)
	if err := budget.reserveBytes(termStateBytes); err != nil {
		return nil, err
	}
	defer budget.releaseBytes(termStateBytes)

	var documentCount, totalLength uint64
	var documentFrequency []uint64
	if opts.Scoring == FTSScoringBM25 || opts.MaxQueryTerms > 0 || opts.MaxTermDFRatio > 0 {
		var err error
		documentCount, totalLength, documentFrequency, err = ftsBM25CorpusStats(ctx, graph, terms, opts, budget)
		if err != nil {
			return nil, err
		}
		if documentCount == 0 || totalLength == 0 {
			return nil, nil
		}
		terms, documentFrequency = pruneQueryTermsByDF(terms, documentFrequency, documentCount, opts)
		if len(terms) == 0 {
			return []FTSSearchResult{}, nil
		}
	}
	limit := uint64(opts.Limit)
	if limit == 0 {
		limit = 10
	}
	capacity := limit
	results := make([]FTSSearchResult, 0, int(capacity))
	averageLength := float64(0)
	if documentCount != 0 {
		averageLength = float64(totalLength) / float64(documentCount)
	}
	matchesFilter, hasFilter := ftsOptionsFilter(opts)
	err = graph.VisitFTS(store.WithPageReadBudget(ctx, budget), func(nodeID uint64, record *store.FTSRecord) error {
		if hasFilter && !matchesFilter(nodeID) {
			return nil
		}
		tokens, tokenBytes, err := ftsRecordTokens(ctx, record, opts.Analyzer, budget)
		if err != nil {
			return err
		}
		frequencies, frequencyBytes, err := ftsTermFrequencies(tokens, terms, opts, budget)
		budget.releaseBytes(tokenBytes)
		if err != nil {
			return err
		}
		scoreWork := uint64(len(frequencies))
		if opts.Scoring == FTSScoringBM25 {
			scoreWork = saturatingAdd(scoreWork, uint64(len(frequencies)))
		}
		if err := budget.add(scoreWork); err != nil {
			budget.releaseBytes(frequencyBytes)
			return err
		}
		var score float64
		if opts.Scoring == FTSScoringBM25 {
			score = bm25Score(frequencies, documentFrequency, uint64(len(tokens)), documentCount, averageLength)
		} else {
			score = frequencyScore(frequencies)
		}
		budget.releaseBytes(frequencyBytes)
		if score > 0 {
			var pushErr error
			results, pushErr = pushFTSResultBudget(results, FTSSearchResult{NodeID: nodeID, Score: float32(score)}, int(capacity), budget)
			if pushErr != nil {
				return pushErr
			}
		}
		return nil
	})
	if err != nil {
		return nil, pageStorageOpenError(err)
	}
	if err := sortFTSResultsBudget(results, budget); err != nil {
		return nil, err
	}
	return results, nil
}

func ftsBM25CorpusStats(ctx context.Context, graph *store.GraphState, terms []string, opts FTSSearchOptions, budget *directSearchBudget) (uint64, uint64, []uint64, error) {
	frequencies := make([]uint64, len(terms))
	var documentCount, totalLength uint64
	err := graph.VisitFTS(store.WithPageReadBudget(ctx, budget), func(_ uint64, record *store.FTSRecord) error {
		if err := budget.add(1); err != nil {
			return err
		}
		tokens, tokenBytes, err := ftsRecordTokens(ctx, record, opts.Analyzer, budget)
		if err != nil {
			return err
		}
		matches, matchBytes, err := ftsTermFrequencies(tokens, terms, opts, budget)
		budget.releaseBytes(tokenBytes)
		if err != nil {
			return err
		}
		for index, count := range matches {
			if err := budget.add(1); err != nil {
				budget.releaseBytes(matchBytes)
				return err
			}
			if count != 0 {
				frequencies[index]++
			}
		}
		budget.releaseBytes(matchBytes)
		totalLength = saturatingAdd(totalLength, uint64(len(tokens)))
		documentCount++
		return nil
	})
	if err != nil {
		return 0, 0, nil, pageStorageOpenError(err)
	}
	return documentCount, totalLength, frequencies, budget.check()
}

func ftsAnalyzeText(ctx context.Context, text string, analyzer FTSAnalyzer, maxBytes uint64) ([]string, error) {
	switch analyzer {
	case FTSAnalyzerEnglishPorter:
		return search.AnalyzeEnglishPorterContextWithLimit(ctx, text, maxBytes)
	case FTSAnalyzerCJKBigram:
		return search.AnalyzeCJKBigram(ctx, text, maxBytes)
	case FTSAnalyzerTrigram:
		return search.AnalyzeTrigram(ctx, text, maxBytes)
	default:
		return search.TokenizeContextWithLimit(ctx, text, maxBytes)
	}
}

func ftsAnalyzeQuery(ctx context.Context, query string, analyzer FTSAnalyzer, budget *directSearchBudget) ([]string, uint64, error) {
	tokens, err := ftsAnalyzeText(ctx, query, analyzer, budget.maxBytes-budget.bytes)
	if errors.Is(err, search.ErrTokenizationLimit) {
		return nil, 0, fmt.Errorf("%w: search query exceeds memory budget", ErrResourceLimit)
	}
	if err != nil {
		return nil, 0, err
	}
	bytes := ftsTokenBytes(tokens)
	if err := budget.reserveBytes(bytes); err != nil {
		return nil, 0, err
	}
	return tokens, bytes, nil
}

func ftsRecordTokens(ctx context.Context, record *store.FTSRecord, analyzer FTSAnalyzer, budget *directSearchBudget) ([]string, uint64, error) {
	if record == nil {
		return nil, 0, nil
	}
	if analyzer == FTSAnalyzerStandard {
		if err := budget.add(uint64(max(1, len(record.Tokens)))); err != nil {
			return nil, 0, err
		}
		return record.Tokens, 0, nil
	}
	if err := budget.add(max(uint64(1), (uint64(len(record.Text))+63)/64)); err != nil {
		return nil, 0, err
	}
	tokens, err := ftsAnalyzeText(ctx, record.Text, analyzer, budget.maxBytes-budget.bytes)
	if errors.Is(err, search.ErrTokenizationLimit) {
		return nil, 0, fmt.Errorf("%w: FTS analyzer scratch exceeds memory budget", ErrResourceLimit)
	}
	if err != nil {
		return nil, 0, err
	}
	bytes := ftsTokenBytes(tokens)
	if err := budget.reserveBytes(bytes); err != nil {
		return nil, 0, err
	}
	if err := budget.add(uint64(max(1, len(tokens)))); err != nil {
		budget.releaseBytes(bytes)
		return nil, 0, err
	}
	return tokens, bytes, nil
}

func ftsTokenBytes(tokens []string) uint64 {
	bytes := saturatingMul(uint64(len(tokens)), 32)
	for _, token := range tokens {
		bytes = saturatingAdd(bytes, uint64(len(token)))
	}
	return bytes
}

func ftsTermFrequencies(tokens, terms []string, opts FTSSearchOptions, budget *directSearchBudget) ([]uint64, uint64, error) {
	bytes := saturatingMul(uint64(len(terms)), 8)
	maxFuzzyFrequency := opts.Scoring == FTSScoringFrequency && opts.MaxDistance != 0
	if maxFuzzyFrequency {
		bytes = saturatingAdd(bytes, saturatingMul(uint64(len(tokens)), 48))
	}
	if err := budget.reserveBytes(bytes); err != nil {
		return nil, 0, err
	}
	frequencies := make([]uint64, len(terms))
	if maxFuzzyFrequency {
		counts := make(map[string]uint64, len(tokens))
		for _, token := range tokens {
			if err := budget.add(1); err != nil {
				budget.releaseBytes(bytes)
				return nil, 0, err
			}
			counts[token]++
		}
		for termIndex, term := range terms {
			for token, count := range counts {
				if err := budget.add(1); err != nil {
					budget.releaseBytes(bytes)
					return nil, 0, err
				}
				match, err := fuzzyTokenMatchBudget(term, token, opts.MaxDistance, opts.MinTermLength, budget)
				if err != nil {
					budget.releaseBytes(bytes)
					return nil, 0, err
				}
				if match && count > frequencies[termIndex] {
					frequencies[termIndex] = count
				}
			}
		}
		return frequencies, bytes, nil
	}
	for termIndex, term := range terms {
		for _, token := range tokens {
			if err := budget.add(1); err != nil {
				budget.releaseBytes(bytes)
				return nil, 0, err
			}
			match, err := fuzzyTokenMatchBudget(term, token, opts.MaxDistance, opts.MinTermLength, budget)
			if err != nil {
				budget.releaseBytes(bytes)
				return nil, 0, err
			}
			if match {
				frequencies[termIndex]++
			}
		}
	}
	return frequencies, bytes, nil
}

func uniqueFTSTerms(terms []string, budget *directSearchBudget) ([]string, error) {
	bytes := saturatingMul(uint64(len(terms)), 48)
	for _, term := range terms {
		bytes = saturatingAdd(bytes, uint64(len(term)))
	}
	if err := budget.reserveBytes(bytes); err != nil {
		return nil, err
	}
	defer budget.releaseBytes(bytes)
	seen := make(map[string]struct{}, len(terms))
	out := terms[:0]
	for _, term := range terms {
		if err := budget.add(uint64(max(1, len(term)))); err != nil {
			return nil, err
		}
		if _, ok := seen[term]; ok {
			continue
		}
		seen[term] = struct{}{}
		out = append(out, term)
	}
	return out, nil
}

func bm25Score(frequencies, documentFrequency []uint64, documentLength, documentCount uint64, averageLength float64) float64 {
	if documentLength == 0 || documentCount == 0 || averageLength == 0 {
		return 0
	}
	var score float64
	for index, frequency := range frequencies {
		if frequency == 0 || documentFrequency[index] == 0 {
			continue
		}
		df := min(documentFrequency[index], documentCount)
		idf := math.Log(1 + (float64(documentCount-df)+0.5)/(float64(df)+0.5))
		denominator := float64(frequency) + bm25K1*(1-bm25B+bm25B*float64(documentLength)/averageLength)
		score += idf * float64(frequency) * (bm25K1 + 1) / denominator
	}
	return score
}

func frequencyScore(frequencies []uint64) float64 {
	var score uint64
	for _, frequency := range frequencies {
		score = saturatingAdd(score, frequency)
	}
	return float64(score)
}

func pushFTSResultBudget(heap []FTSSearchResult, value FTSSearchResult, limit int, budget *directSearchBudget) ([]FTSSearchResult, error) {
	steps := uint64(1)
	for size := len(heap); size > 1; size >>= 1 {
		steps++
	}
	if err := budget.add(steps); err != nil {
		return nil, err
	}
	return pushFTSResult(heap, value, limit), nil
}

func sortFTSResultsBudget(results []FTSSearchResult, budget *directSearchBudget) error {
	if len(results) < 2 {
		return budget.check()
	}
	bytes := saturatingMul(uint64(len(results)), 16)
	if err := budget.reserveBytes(bytes); err != nil {
		return err
	}
	defer budget.releaseBytes(bytes)
	scratch := make([]FTSSearchResult, len(results))
	for width := 1; width < len(results); width *= 2 {
		for left := 0; left < len(results); left += 2 * width {
			middle := min(left+width, len(results))
			right := min(left+2*width, len(results))
			i, j, out := left, middle, left
			for i < middle && j < right {
				if err := budget.add(1); err != nil {
					return err
				}
				if compareFTSResult(results[i], results[j]) <= 0 {
					scratch[out] = results[i]
					i++
				} else {
					scratch[out] = results[j]
					j++
				}
				out++
			}
			out += copy(scratch[out:], results[i:middle])
			copy(scratch[out:], results[j:right])
		}
		copy(results, scratch)
		if err := budget.check(); err != nil {
			return err
		}
	}
	return nil
}
