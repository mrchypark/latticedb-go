package store

import "sync/atomic"

// PageGraphScanMetrics is an opt-in test measurement of posting filtering and
// edge decoding. Callers disable it before latency measurements.
type PageGraphScanMetrics struct {
	TypedPostings uint64
	TypeMatches   uint64
	EdgesDecoded  uint64
}

var pageGraphScanMetrics struct {
	enabled       atomic.Bool
	typedPostings atomic.Uint64
	typeMatches   atomic.Uint64
	edgesDecoded  atomic.Uint64
}

func SetPageGraphScanMetricsEnabled(enabled bool) {
	pageGraphScanMetrics.enabled.Store(enabled)
}

func ResetPageGraphScanMetrics() {
	pageGraphScanMetrics.typedPostings.Store(0)
	pageGraphScanMetrics.typeMatches.Store(0)
	pageGraphScanMetrics.edgesDecoded.Store(0)
}

func SnapshotPageGraphScanMetrics() PageGraphScanMetrics {
	return PageGraphScanMetrics{
		TypedPostings: pageGraphScanMetrics.typedPostings.Load(),
		TypeMatches:   pageGraphScanMetrics.typeMatches.Load(),
		EdgesDecoded:  pageGraphScanMetrics.edgesDecoded.Load(),
	}
}

func recordTypedPosting(matched bool) {
	if !pageGraphScanMetrics.enabled.Load() {
		return
	}
	pageGraphScanMetrics.typedPostings.Add(1)
	if matched {
		pageGraphScanMetrics.typeMatches.Add(1)
	}
}

func recordPageEdgeDecoded() {
	if pageGraphScanMetrics.enabled.Load() {
		pageGraphScanMetrics.edgesDecoded.Add(1)
	}
}
