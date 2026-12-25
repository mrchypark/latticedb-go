package latticedb

import "github.com/mrchypark/latticedb-go/internal/search"

// HighlightOptions configures snippet extraction and term highlighting.
type HighlightOptions = search.HighlightOptions

// FTSHighlight extracts a UTF-8 safe context snippet with matching query terms
// wrapped in OpenTag..CloseTag (default <em>..</em>).
func FTSHighlight(text, query string, opts HighlightOptions) string {
	return search.HighlightSnippet(text, query, opts)
}

// FTSParsedQuery represents a parsed full-text query with phrases, exclusions, and prefixes.
type FTSParsedQuery = search.FTSParsedQuery

// ParseFTSQuery parses an FTS query string supporting "exact phrases",
// -exclusions, prefix* wildcards, and standard terms.
func ParseFTSQuery(raw string) FTSParsedQuery {
	return search.ParseFTSQuery(raw)
}
