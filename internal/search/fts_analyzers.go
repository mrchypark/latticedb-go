package search

import (
	"context"
	"strings"
	"unicode"
)

func isCJKRune(r rune) bool {
	return unicode.In(r, unicode.Hangul, unicode.Han, unicode.Hiragana, unicode.Katakana)
}

// AnalyzeCJKBigram tokenizes text for multilingual (Korean/Japanese/Chinese +
// Latin) retrieval: CJK runs are emitted as overlapping character bigrams
// (single-rune CJK runs emit the 1-rune token), while Latin/numeric runs are
// emitted as lowercase word tokens.
func AnalyzeCJKBigram(ctx context.Context, text string, maxLogicalBytes uint64) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var tokens []string
	var usedBytes uint64
	emit := func(tok string) error {
		if tok == "" {
			return nil
		}
		usedBytes += 16 + uint64(len(tok))
		if maxLogicalBytes > 0 && usedBytes > maxLogicalBytes {
			return ErrTokenizationLimit
		}
		tokens = append(tokens, tok)
		return nil
	}

	var latinBuf strings.Builder
	var cjkRun []rune
	flushLatin := func() error {
		if latinBuf.Len() == 0 {
			return nil
		}
		s := latinBuf.String()
		latinBuf.Reset()
		return emit(s)
	}
	flushCJK := func() error {
		if len(cjkRun) == 0 {
			return nil
		}
		if len(cjkRun) == 1 {
			err := emit(string(cjkRun))
			cjkRun = cjkRun[:0]
			return err
		}
		for i := 0; i+1 < len(cjkRun); i++ {
			if err := emit(string(cjkRun[i : i+2])); err != nil {
				cjkRun = cjkRun[:0]
				return err
			}
		}
		cjkRun = cjkRun[:0]
		return nil
	}

	runeCount := 0
	for _, r := range text {
		if runeCount&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		runeCount++
		if isCJKRune(r) {
			if err := flushLatin(); err != nil {
				return nil, err
			}
			cjkRun = append(cjkRun, unicode.ToLower(r))
			if maxLogicalBytes > 0 && usedBytes+uint64(len(cjkRun)*4) > maxLogicalBytes {
				return nil, ErrTokenizationLimit
			}
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if err := flushCJK(); err != nil {
				return nil, err
			}
			latinBuf.WriteRune(unicode.ToLower(r))
			if maxLogicalBytes > 0 && usedBytes+uint64(latinBuf.Len()) > maxLogicalBytes {
				return nil, ErrTokenizationLimit
			}
			continue
		}
		if err := flushLatin(); err != nil {
			return nil, err
		}
		if err := flushCJK(); err != nil {
			return nil, err
		}
	}
	if err := flushLatin(); err != nil {
		return nil, err
	}
	if err := flushCJK(); err != nil {
		return nil, err
	}
	return tokens, ctx.Err()
}

// AnalyzeTrigram emits overlapping 3-character n-grams over letter/digit runs
// for substring and code/identifier recall. Runs shorter than 3 runes emit the
// run as-is.
func AnalyzeTrigram(ctx context.Context, text string, maxLogicalBytes uint64) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var tokens []string
	var usedBytes uint64
	emit := func(tok string) error {
		if tok == "" {
			return nil
		}
		usedBytes += 16 + uint64(len(tok))
		if maxLogicalBytes > 0 && usedBytes > maxLogicalBytes {
			return ErrTokenizationLimit
		}
		tokens = append(tokens, tok)
		return nil
	}

	var run []rune
	flush := func() error {
		if len(run) == 0 {
			return nil
		}
		if len(run) < 3 {
			err := emit(string(run))
			run = run[:0]
			return err
		}
		for i := 0; i+2 < len(run); i++ {
			if err := emit(string(run[i : i+3])); err != nil {
				run = run[:0]
				return err
			}
		}
		run = run[:0]
		return nil
	}

	runeCount := 0
	for _, r := range text {
		if runeCount&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		runeCount++
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			run = append(run, unicode.ToLower(r))
			if maxLogicalBytes > 0 && usedBytes+uint64(len(run)*4) > maxLogicalBytes {
				return nil, ErrTokenizationLimit
			}
		} else {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return tokens, ctx.Err()
}

// HighlightOptions configures snippet extraction and term highlighting.
type HighlightOptions struct {
	OpenTag       string
	CloseTag      string
	Ellipsis      string
	FragmentChars int
	MaxFragments  int
}

// HighlightSnippet extracts UTF-8 safe context snippets from text with matching
// query terms wrapped in OpenTag..CloseTag.
func HighlightSnippet(text, query string, opts HighlightOptions) string {
	if text == "" {
		return ""
	}
	openTag := opts.OpenTag
	if openTag == "" {
		openTag = "<em>"
	}
	closeTag := opts.CloseTag
	if closeTag == "" {
		closeTag = "</em>"
	}
	ellipsis := opts.Ellipsis
	if ellipsis == "" {
		ellipsis = "..."
	}
	fragChars := opts.FragmentChars
	if fragChars <= 0 {
		fragChars = 80
	}
	maxFrags := opts.MaxFragments
	if maxFrags <= 0 {
		maxFrags = 2
	}

	queryTokens := Tokenize(query)
	if cjk, err := AnalyzeCJKBigram(context.Background(), query, 0); err == nil {
		queryTokens = append(queryTokens, cjk...)
	}
	if len(queryTokens) == 0 {
		runes := []rune(text)
		if len(runes) <= fragChars {
			return text
		}
		return string(runes[:fragChars]) + ellipsis
	}

	runes := []rune(text)
	lowerRunes := make([]rune, len(runes))
	for i, r := range runes {
		lowerRunes[i] = unicode.ToLower(r)
	}

	type span struct{ start, end int }
	var hits []span
	for _, tok := range queryTokens {
		if tok == "" {
			continue
		}
		tokRunes := []rune(tok)
		if len(tokRunes) == 0 {
			continue
		}
		for i := 0; i+len(tokRunes) <= len(lowerRunes); i++ {
			match := true
			for j := range tokRunes {
				if lowerRunes[i+j] != tokRunes[j] {
					match = false
					break
				}
			}
			if match {
				hits = append(hits, span{start: i, end: i + len(tokRunes)})
			}
		}
	}
	if len(hits) == 0 {
		if len(runes) <= fragChars {
			return text
		}
		return string(runes[:fragChars]) + ellipsis
	}

	// Sort and merge overlapping hit spans.
	for i := 1; i < len(hits); i++ {
		for j := i; j > 0 && (hits[j].start < hits[j-1].start || (hits[j].start == hits[j-1].start && hits[j].end > hits[j-1].end)); j-- {
			hits[j], hits[j-1] = hits[j-1], hits[j]
		}
	}
	mergedHits := hits[:0]
	for _, h := range hits {
		if len(mergedHits) == 0 || h.start > mergedHits[len(mergedHits)-1].end {
			mergedHits = append(mergedHits, h)
		} else if h.end > mergedHits[len(mergedHits)-1].end {
			mergedHits[len(mergedHits)-1].end = h.end
		}
	}

	// Build context windows around hits and merge overlapping windows.
	half := fragChars / 2
	var windows []span
	for _, h := range mergedHits {
		ws := max(0, h.start-half)
		we := min(len(runes), h.end+half)
		if len(windows) == 0 || ws > windows[len(windows)-1].end {
			windows = append(windows, span{start: ws, end: we})
		} else if we > windows[len(windows)-1].end {
			windows[len(windows)-1].end = we
		}
		if len(windows) >= maxFrags {
			break
		}
	}

	var out strings.Builder
	for wi, w := range windows {
		if wi > 0 {
			out.WriteString(" " + ellipsis + " ")
		} else if w.start > 0 {
			out.WriteString(ellipsis)
		}
		pos := w.start
		for _, h := range mergedHits {
			if h.end <= w.start || h.start >= w.end {
				continue
			}
			hs := max(h.start, w.start)
			he := min(h.end, w.end)
			if hs > pos {
				out.WriteString(string(runes[pos:hs]))
			}
			out.WriteString(openTag)
			out.WriteString(string(runes[hs:he]))
			out.WriteString(closeTag)
			pos = he
		}
		if pos < w.end {
			out.WriteString(string(runes[pos:w.end]))
		}
		if wi == len(windows)-1 && w.end < len(runes) {
			out.WriteString(ellipsis)
		}
	}
	return out.String()
}

// FTSParsedQuery represents a parsed full-text query supporting phrases ("..."),
// exclusions (-term / -"phrase"), prefixes (term*), and positive terms.
type FTSParsedQuery struct {
	Terms           []string
	Prefixes        []string
	Phrases         [][]string
	ExcludedTerms   []string
	ExcludedPhrases [][]string
}

// ParseFTSQuery parses an FTS query string supporting "exact phrases",
// -exclusions, prefix* wildcards, and standard terms.
func ParseFTSQuery(raw string) FTSParsedQuery {
	var parsed FTSParsedQuery
	i := 0
	n := len(raw)
	for i < n {
		for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\n' || raw[i] == '\r') {
			i++
		}
		if i >= n {
			break
		}
		negated := false
		if raw[i] == '-' && i+1 < n && raw[i+1] != ' ' {
			negated = true
			i++
		}
		if raw[i] == '"' {
			i++
			start := i
			for i < n && raw[i] != '"' {
				i++
			}
			phrase := Tokenize(raw[start:i])
			if i < n && raw[i] == '"' {
				i++
			}
			if len(phrase) > 0 {
				if negated {
					parsed.ExcludedPhrases = append(parsed.ExcludedPhrases, phrase)
				} else {
					parsed.Phrases = append(parsed.Phrases, phrase)
					parsed.Terms = append(parsed.Terms, phrase...)
				}
			}
			continue
		}
		start := i
		for i < n && raw[i] != ' ' && raw[i] != '\t' && raw[i] != '\n' && raw[i] != '\r' {
			i++
		}
		word := raw[start:i]
		if strings.EqualFold(word, "OR") || strings.EqualFold(word, "AND") {
			continue
		}
		isPrefix := !negated && len(word) > 1 && strings.HasSuffix(word, "*")
		if isPrefix {
			toks := Tokenize(strings.TrimSuffix(word, "*"))
			parsed.Prefixes = append(parsed.Prefixes, toks...)
			continue
		}
		toks := Tokenize(word)
		if negated {
			parsed.ExcludedTerms = append(parsed.ExcludedTerms, toks...)
		} else {
			parsed.Terms = append(parsed.Terms, toks...)
		}
	}
	return parsed
}
