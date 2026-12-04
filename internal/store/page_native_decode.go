package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"unicode/utf8"
)

// The page decoder owns only values that the published record retains. It
// intentionally uses binaryDecoder's admission before each container
// allocation; pageReadScope keeps its conservative decoded multiplier.
func decodeNativePageNode(d *binaryDecoder, materialize bool) *NodeRecord {
	node := &NodeRecord{ID: d.u()}
	if d.err != nil {
		return node
	}
	node.Labels = d.strings()
	var walk valueWalk // Binary values cannot contain reference cycles.
	node.Properties = decodeNativePageProperties(d, 0, &walk, materialize)
	return node
}

func decodeNativePageEdge(d *binaryDecoder, materialize bool) *EdgeRecord {
	edge := &EdgeRecord{ID: d.u(), SourceID: d.u(), TargetID: d.u(), Type: d.str()}
	if d.err != nil {
		return edge
	}
	var walk valueWalk
	edge.Properties = decodeNativePageProperties(d, 0, &walk, materialize)
	return edge
}

func decodeNativePageProperties(d *binaryDecoder, depth int, walk *valueWalk, materialize bool) Properties {
	if depth > maxBinaryValueDepth {
		d.err = fmt.Errorf("%w: property nesting", ErrValueLimit)
		return Properties{}
	}
	n := d.length(208)
	if n < 0 {
		return Properties{}
	}
	// A present, empty property map decodes through the legacy path to the
	// zero Properties value, whose entries remain nil.
	if n == 0 {
		return Properties{}
	}
	if err := walk.add(n); err != nil {
		d.err = err
		return Properties{}
	}
	// Keep keys until sorting even for topology mode. The full decoder reports
	// a duplicate only after it has parsed every value, so this keeps the same
	// validation and admission trace while discarding the values themselves.
	entries := make([]propertyEntry, 0, n)
	for range n {
		key := d.str()
		if d.err != nil {
			return Properties{}
		}
		if err := walk.addBytes(len(key)); err != nil {
			d.err = fmt.Errorf("property %q: %w", key, err)
			return Properties{}
		}
		value := decodeNativePageValue(d, depth, walk, materialize)
		if d.err != nil {
			return Properties{}
		}
		if materialize {
			entries = append(entries, propertyEntry{InternString(key), typedPropertyValue(value)})
		} else {
			entries = append(entries, propertyEntry{key: key})
		}
	}
	properties := Properties{entries: entries}
	properties.sort()
	for i := 1; i < len(properties.entries); i++ {
		if properties.entries[i-1].key == properties.entries[i].key {
			d.err = errors.New("duplicate binary property key")
			return Properties{}
		}
	}
	if !materialize {
		return Properties{}
	}
	return properties
}

func decodeNativePageMap(d *binaryDecoder, depth int, walk *valueWalk, materialize bool) map[string]any {
	if depth > maxBinaryValueDepth {
		d.err = fmt.Errorf("%w: property nesting", ErrValueLimit)
		return nil
	}
	n := d.length(208)
	if n < 0 {
		// decodePropertyMapRaw(nil) normalizes to an allocated empty map.
		if d.err == nil {
			return make(map[string]any)
		}
		return nil
	}
	if err := walk.add(n); err != nil {
		d.err = err
		return nil
	}
	values := make(map[string]any, n)
	for range n {
		key := d.str()
		if d.err != nil {
			return nil
		}
		if _, exists := values[key]; exists {
			d.err = errors.New("duplicate binary property key")
			return nil
		}
		values[key] = nil
		if err := walk.addBytes(len(key)); err != nil {
			d.err = fmt.Errorf("property %q: %w", key, err)
			return nil
		}
		value := decodeNativePageValue(d, depth, walk, materialize)
		if d.err != nil {
			return nil
		}
		if materialize {
			values[InternString(key)] = value
		}
	}
	return values
}

func decodeNativePageValue(d *binaryDecoder, depth int, walk *valueWalk, materialize bool) any {
	if d.err != nil {
		return nil
	}
	if depth > maxBinaryValueDepth || depth > maxValueDepth {
		d.err = fmt.Errorf("%w: property nesting", ErrValueLimit)
		return nil
	}
	tag, err := d.ReadByte()
	if err != nil {
		return nil
	}
	switch tag {
	case binaryNullValue:
		return nil
	case binaryBoolValue:
		flag, err := d.ReadByte()
		if err != nil {
			return nil
		}
		if flag > 1 {
			d.err = errors.New("invalid binary boolean")
			return nil
		}
		if materialize {
			return flag == 1
		}
		return nil
	case binaryIntValue:
		value := d.i()
		if materialize {
			return value
		}
		return nil
	case binaryFloatValue:
		d.read(d.scratch[:8])
		value := math.Float64frombits(binary.BigEndian.Uint64(d.scratch[:8]))
		if d.err == nil && (math.IsNaN(value) || math.IsInf(value, 0)) {
			d.err = errors.New("non-finite binary property")
		}
		if materialize {
			return value
		}
		return nil
	case binaryStringValue:
		value, byteCount := decodeNativePageString(d, materialize)
		if d.err == nil {
			if err := walk.addBytes(byteCount); err != nil {
				d.err = err
				return nil
			}
		}
		if materialize {
			return InternString(value)
		}
		return nil
	case binaryBytesValue:
		value, byteCount := decodeNativePageBytes(d, materialize)
		if len(value) == 0 {
			value = nil
		}
		if d.err == nil {
			if err := walk.addBytes(byteCount); err != nil {
				d.err = err
			}
		}
		if materialize {
			return value
		}
		return nil
	case binaryVectorValue:
		n := d.length(4)
		if n < 0 {
			if d.err == nil {
				return []float32(nil)
			}
			return nil
		}
		if n == 0 {
			return []float32(nil)
		}
		if uint64(n) > d.remaining/4 {
			d.err = io.ErrUnexpectedEOF
			return nil
		}
		if err := walk.addBytes(n * 4); err != nil {
			d.err = err
			return nil
		}
		var value []float32
		if materialize {
			value = make([]float32, n)
		}
		for i := 0; i < n; i++ {
			d.read(d.scratch[:4])
			item := math.Float32frombits(binary.BigEndian.Uint32(d.scratch[:4]))
			if materialize {
				value[i] = item
			}
			if d.err != nil || math.IsNaN(float64(item)) || math.IsInf(float64(item), 0) {
				if d.err == nil {
					d.err = errors.New("non-finite binary vector")
				}
				return nil
			}
		}
		if materialize {
			return value
		}
		return nil
	case binaryListValue:
		n := d.length(136)
		if n < 0 {
			// decodeValue(nil list) followed by normalizeValue produces a
			// non-nil empty []any. Preserve that published value exactly.
			if d.err == nil {
				return make([]any, 0)
			}
			return nil
		}
		if err := walk.add(n); err != nil {
			d.err = err
			return nil
		}
		var value []any
		if materialize {
			value = make([]any, n)
		}
		for i := 0; i < n; i++ {
			item := decodeNativePageValue(d, depth+1, walk, materialize)
			if materialize {
				value[i] = item
			}
			if d.err != nil {
				return nil
			}
		}
		if materialize {
			return value
		}
		return nil
	case binaryMapValue:
		value := decodeNativePageMap(d, depth+1, walk, materialize)
		if materialize {
			return value
		}
		return nil
	case binaryEmptyValue:
		d.err = errors.New("unknown stored value kind \"\"")
		return nil
	default:
		d.err = fmt.Errorf("unknown binary property tag %d", tag)
		return nil
	}
}

// decodeNativePageString preserves binaryDecoder.str's logical admission and
// validation while topology decoding advances a byte-backed payload without
// copying a property value that the returned record will not retain.
func decodeNativePageString(d *binaryDecoder, materialize bool) (string, int) {
	if materialize || d.data == nil {
		value := d.str()
		return value, len(value)
	}
	size := d.u()
	if d.err != nil {
		return "", 0
	}
	if size > d.remaining || size > uint64(^uint(0)>>1) {
		d.err = fmt.Errorf("%w: invalid binary string length", ErrLoadResourceLimit)
		return "", 0
	}
	if !d.reserve(size, 2) {
		return "", 0
	}
	data := (*d.data)[:int(size)]
	*d.data = (*d.data)[int(size):]
	d.remaining -= size
	if !utf8.Valid(data) {
		d.err = errors.New("invalid UTF-8 in binary string")
	}
	return "", int(size)
}

func decodeNativePageBytes(d *binaryDecoder, materialize bool) ([]byte, int) {
	if materialize || d.data == nil {
		value := d.bytes()
		return value, len(value)
	}
	n := d.length(1)
	if n < 0 {
		return nil, 0
	}
	*d.data = (*d.data)[n:]
	d.remaining -= uint64(n)
	return nil, n
}
