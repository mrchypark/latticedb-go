package store

import (
	"bytes"
	"encoding/binary"
	"math"
)

const (
	sortableTagNull   byte = 0x01
	sortableTagBool   byte = 0x02
	sortableTagNumber byte = 0x03
	sortableTagString byte = 0x04
	sortableTagBytes  byte = 0x05

	// maxSortableRawBytes caps string/byte range-key prefixes so composite bbolt
	// keys stay well below bbolt's 32 KiB MaxKeySize while preserving prefix order.
	maxSortableRawBytes = 512
)

// PropertyRangeOptions configures an ordered property index range or prefix scan.
type PropertyRangeOptions struct {
	Min          any
	HasMin       bool
	MinInclusive bool
	Max          any
	HasMax       bool
	MaxInclusive bool
	Prefix       string
	HasPrefix    bool
	Descending   bool
	Limit        uint
}

// EncodeSortablePropertyValue encodes scalar property values into a bytewise
// order-preserving representation compatible with Cypher comparison order:
//   - int64 and finite float64 share a unified, lossless total order (so int64(3)
//     and float64(3.0) produce identical keys, and 64-bit timestamps keep full
//     precision via a 2-byte exact residual).
//   - strings and byte slices use null-escaped UTF-8/byte encoding terminated by
//     0x00 0x00 so lexicographic byte order matches string order and STARTS WITH
//     maps directly to a prefix scan.
//
// Returns (nil, false) for non-scalar values (lists, maps, vectors) or non-finite floats.
func EncodeSortablePropertyValue(value any) ([]byte, bool) {
	switch v := value.(type) {
	case nil:
		return []byte{sortableTagNull}, true
	case bool:
		if v {
			return []byte{sortableTagBool, 0x01}, true
		}
		return []byte{sortableTagBool, 0x00}, true
	case int:
		return encodeSortableInt64(int64(v)), true
	case int8:
		return encodeSortableInt64(int64(v)), true
	case int16:
		return encodeSortableInt64(int64(v)), true
	case int32:
		return encodeSortableInt64(int64(v)), true
	case int64:
		return encodeSortableInt64(v), true
	case uint:
		if uint64(v) > math.MaxInt64 {
			return nil, false
		}
		return encodeSortableInt64(int64(v)), true
	case uint8:
		return encodeSortableInt64(int64(v)), true
	case uint16:
		return encodeSortableInt64(int64(v)), true
	case uint32:
		return encodeSortableInt64(int64(v)), true
	case uint64:
		if v > math.MaxInt64 {
			return nil, false
		}
		return encodeSortableInt64(int64(v)), true
	case float32:
		return encodeSortableFloat64Value(float64(v))
	case float64:
		return encodeSortableFloat64Value(v)
	case string:
		return encodeSortableString(v), true
	case []byte:
		return encodeSortableBytes(v), true
	default:
		return nil, false
	}
}

func encodeSortableInt64(v int64) []byte {
	f := float64(v)
	// Ensure f is the largest finite float64 <= v so residual = v - int64(f) >= 0.
	if f >= float64(uint64(1)<<63) || int64(f) > v {
		f = math.Nextafter(f, math.Inf(-1))
	}
	if f == 0 {
		f = 0 // normalize -0.0
	}
	residual := uint16(v - int64(f))
	var out [11]byte
	out[0] = sortableTagNumber
	binary.BigEndian.PutUint64(out[1:9], sortableFloat64Bits(f))
	binary.BigEndian.PutUint16(out[9:11], residual)
	return out[:]
}

func encodeSortableFloat64Value(f float64) ([]byte, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, false
	}
	if f == 0 {
		f = 0 // normalize -0.0 to +0.0
	}
	var out [11]byte
	out[0] = sortableTagNumber
	binary.BigEndian.PutUint64(out[1:9], sortableFloat64Bits(f))
	// residual is 0 for all float64 values.
	return out[:] , true
}

func sortableFloat64Bits(f float64) uint64 {
	bits := math.Float64bits(f)
	if bits&(1<<63) != 0 {
		return ^bits
	}
	return bits ^ (1 << 63)
}

func encodeSortableString(s string) []byte {
	if len(s) > maxSortableRawBytes {
		s = s[:maxSortableRawBytes]
	}
	out := make([]byte, 0, len(s)+3)
	out = append(out, sortableTagString)
	for i := 0; i < len(s); i++ {
		if s[i] == 0x00 {
			out = append(out, 0x00, 0xFF)
		} else {
			out = append(out, s[i])
		}
	}
	out = append(out, 0x00, 0x00)
	return out
}

func encodeSortableStringPrefix(s string) []byte {
	if len(s) > maxSortableRawBytes {
		s = s[:maxSortableRawBytes]
	}
	out := make([]byte, 0, len(s)+1)
	out = append(out, sortableTagString)
	for i := 0; i < len(s); i++ {
		if s[i] == 0x00 {
			out = append(out, 0x00, 0xFF)
		} else {
			out = append(out, s[i])
		}
	}
	return out
}

func encodeSortableBytes(b []byte) []byte {
	if len(b) > maxSortableRawBytes {
		b = b[:maxSortableRawBytes]
	}
	out := make([]byte, 0, len(b)+3)
	out = append(out, sortableTagBytes)
	for _, c := range b {
		if c == 0x00 {
			out = append(out, 0x00, 0xFF)
		} else {
			out = append(out, c)
		}
	}
	out = append(out, 0x00, 0x00)
	return out
}

// PropertyRangeKeyBounds computes the [start, end) byte bounds under basePrefix
// for an ordered property range or prefix scan. Returns ok=false if the range
// is provably empty or contains an unindexable bound value.
func PropertyRangeKeyBounds(basePrefix []byte, opts PropertyRangeOptions) (start, end []byte, ok bool) {
	return propertyRangeKeyBounds(basePrefix, opts)
}

// PropertyRangeHasTruncatedBound reports whether any bound in opts (or an
// optional composite partition value) meets or exceeds the 512-byte range-key
// prefix cap, meaning index results are a conservative superset that must not
// be truncated by LIMIT before exact post-filtering.
func PropertyRangeHasTruncatedBound(partitionValue any, opts PropertyRangeOptions) bool {
	if boundTruncated(partitionValue) {
		return true
	}
	if opts.HasPrefix && len(opts.Prefix) >= maxSortableRawBytes {
		return true
	}
	if opts.HasMin && boundTruncated(opts.Min) {
		return true
	}
	if opts.HasMax && boundTruncated(opts.Max) {
		return true
	}
	return false
}

func boundTruncated(value any) bool {
	switch v := value.(type) {
	case string:
		return len(v) >= maxSortableRawBytes
	case []byte:
		return len(v) >= maxSortableRawBytes
	default:
		return false
	}
}

func propertyRangeKeyBounds(basePrefix []byte, opts PropertyRangeOptions) (start, end []byte, ok bool) {
	start = bytes.Clone(basePrefix)
	end = pagePrefixEnd(basePrefix)

	var boundTag byte
	if opts.HasPrefix {
		pStart := append(bytes.Clone(basePrefix), encodeSortableStringPrefix(opts.Prefix)...)
		pEnd := pagePrefixEnd(pStart)
		if bytes.Compare(pStart, start) > 0 {
			start = pStart
		}
		if pEnd != nil && (end == nil || bytes.Compare(pEnd, end) < 0) {
			end = pEnd
		}
		boundTag = sortableTagString
	}

	if opts.HasMin {
		minEnc, valid := EncodeSortablePropertyValue(opts.Min)
		if !valid {
			return nil, nil, false
		}
		if boundTag != 0 && boundTag != minEnc[0] {
			return nil, nil, false
		}
		boundTag = minEnc[0]
		minKey := append(bytes.Clone(basePrefix), minEnc...)
		// For values truncated at maxSortableRawBytes, keep the 512B prefix
		// inclusive at the index layer so longer values sharing the prefix are
		// never skipped (callers/WHERE post-filter exact values).
		if !opts.MinInclusive && !boundTruncated(opts.Min) {
			minKey = pagePrefixEnd(minKey)
			if minKey == nil {
				return nil, nil, false
			}
		}
		if bytes.Compare(minKey, start) > 0 {
			start = minKey
		}
		// Restrict upper bound to the same type tag so numeric ranges don't spill into strings.
		tagEnd := pagePrefixEnd(append(bytes.Clone(basePrefix), boundTag))
		if tagEnd != nil && (end == nil || bytes.Compare(tagEnd, end) < 0) {
			end = tagEnd
		}
	}

	if opts.HasMax {
		maxEnc, valid := EncodeSortablePropertyValue(opts.Max)
		if !valid {
			return nil, nil, false
		}
		if boundTag != 0 && boundTag != maxEnc[0] {
			return nil, nil, false
		}
		boundTag = maxEnc[0]
		maxKey := append(bytes.Clone(basePrefix), maxEnc...)
		if opts.MaxInclusive || boundTruncated(opts.Max) {
			maxKey = pagePrefixEnd(maxKey)
		}
		if maxKey != nil && (end == nil || bytes.Compare(maxKey, end) < 0) {
			end = maxKey
		}
		// Restrict lower bound to the same type tag so upper-only ranges don't include earlier types.
		tagStart := append(bytes.Clone(basePrefix), boundTag)
		if bytes.Compare(tagStart, start) > 0 {
			start = tagStart
		}
	}

	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, nil, false
	}
	return start, end, true
}
