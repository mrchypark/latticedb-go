package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
)

const (
	pageNodePropertyRangePostings = "node-property-range-postings"
	pageEdgePropertyRangePostings = "edge-property-range-postings"
)

func pagePropertyRangeBucket(node bool) string {
	if node {
		return pageNodePropertyRangePostings
	}
	return pageEdgePropertyRangePostings
}

func forkPropertyRangeDeltas(source map[PropertyIndexDefinition]map[string]propertyPosting) map[PropertyIndexDefinition]map[string]propertyPosting {
	if source == nil {
		return nil
	}
	clone := make(map[PropertyIndexDefinition]map[string]propertyPosting, len(source))
	for definition, values := range source {
		copyValues := make(map[string]propertyPosting, len(values))
		for key, posting := range values {
			copyValues[key] = forkPropertyPosting(posting)
		}
		clone[definition] = copyValues
	}
	return clone
}

func (data *propertyIndexData) ensureWritableRange() {
	if data.rangeCloned {
		return
	}
	cloned := make(map[string]propertyPosting, len(data.rangeValues))
	for k, v := range data.rangeValues {
		cloned[k] = forkPropertyPosting(v)
	}
	data.rangeValues = cloned
	data.rangeCloned = true
}

func (data *propertyIndexData) addRange(encodedKey string, id uint64) {
	data.ensureWritableRange()
	list := data.rangeValues[encodedKey]
	list.add(id)
	data.rangeValues[encodedKey] = list
}

func (data *propertyIndexData) removeRange(encodedKey string, id uint64) {
	data.ensureWritableRange()
	list, ok := data.rangeValues[encodedKey]
	if !ok {
		return
	}
	list.remove(id)
	if list.len() == 0 {
		delete(data.rangeValues, encodedKey)
	} else {
		data.rangeValues[encodedKey] = list
	}
}

func (indexes *PropertyIndexes) changeRangeDelta(definition PropertyIndexDefinition, encodedKey string, id uint64, add bool) {
	if add {
		if indexes.rangeRemoved != nil {
			if m := indexes.rangeRemoved[definition]; m != nil {
				if list, ok := m[encodedKey]; ok {
					list.remove(id)
					if list.len() == 0 {
						delete(m, encodedKey)
					} else {
						m[encodedKey] = list
					}
				}
			}
		}
		if indexes.rangeAdded == nil {
			indexes.rangeAdded = map[PropertyIndexDefinition]map[string]propertyPosting{}
		}
		m := indexes.rangeAdded[definition]
		if m == nil {
			m = map[string]propertyPosting{}
			indexes.rangeAdded[definition] = m
		}
		list := m[encodedKey]
		list.add(id)
		m[encodedKey] = list
		return
	}
	if indexes.rangeAdded != nil {
		if m := indexes.rangeAdded[definition]; m != nil {
			if list, ok := m[encodedKey]; ok {
				list.remove(id)
				if list.len() == 0 {
					delete(m, encodedKey)
				} else {
					m[encodedKey] = list
				}
			}
		}
	}
	if indexes.rangeRemoved == nil {
		indexes.rangeRemoved = map[PropertyIndexDefinition]map[string]propertyPosting{}
	}
	m := indexes.rangeRemoved[definition]
	if m == nil {
		m = map[string]propertyPosting{}
		indexes.rangeRemoved[definition] = m
	}
	list := m[encodedKey]
	list.add(id)
	m[encodedKey] = list
}

func encodeCompositeSortableKey(primaryVal, secondaryVal any) (string, bool) {
	p1, ok1 := EncodeSortablePropertyValue(primaryVal)
	if !ok1 {
		return "", false
	}
	p2, ok2 := EncodeSortablePropertyValue(secondaryVal)
	if !ok2 {
		return "", false
	}
	combined := make([]byte, len(p1)+len(p2))
	copy(combined, p1)
	copy(combined[len(p1):], p2)
	return string(combined), true
}

// AddProperties indexes an entity's properties for a single-property or
// composite (partition, range) property index.
func (indexes *PropertyIndexes) AddProperties(definition PropertyIndexDefinition, properties Properties, id uint64) error {
	if definition.SecondaryProperty == "" {
		val, ok := properties.Lookup(definition.Property)
		if !ok {
			return nil
		}
		return indexes.Add(definition, val, id)
	}
	val1, ok1 := properties.Lookup(definition.Property)
	val2, ok2 := properties.Lookup(definition.SecondaryProperty)
	if !ok1 || !ok2 {
		return nil
	}
	rk, ok := encodeCompositeSortableKey(val1, val2)
	if !ok {
		return nil
	}
	if !indexes.Has(definition) {
		return nil
	}
	if indexes.page != nil {
		indexes.changeRangeDelta(definition, rk, id, true)
		return nil
	}
	data, ok := indexes.writableDefinition(definition)
	if !ok {
		return nil
	}
	data.addRange(rk, id)
	indexes.definitions[definition] = data
	return nil
}

// RemoveProperties removes an entity's properties from a single-property or
// composite (partition, range) property index.
func (indexes *PropertyIndexes) RemoveProperties(definition PropertyIndexDefinition, properties Properties, id uint64) error {
	if definition.SecondaryProperty == "" {
		val, ok := properties.Lookup(definition.Property)
		if !ok {
			return nil
		}
		return indexes.Remove(definition, val, id)
	}
	val1, ok1 := properties.Lookup(definition.Property)
	val2, ok2 := properties.Lookup(definition.SecondaryProperty)
	if !ok1 || !ok2 {
		return nil
	}
	rk, ok := encodeCompositeSortableKey(val1, val2)
	if !ok {
		return nil
	}
	if !indexes.Has(definition) {
		return nil
	}
	if indexes.page != nil {
		indexes.changeRangeDelta(definition, rk, id, false)
		return nil
	}
	data, ok := indexes.writableDefinition(definition)
	if !ok {
		return nil
	}
	data.removeRange(rk, id)
	indexes.definitions[definition] = data
	return nil
}

// VisitRangeContext streams entity IDs matching an ordered range/prefix scan on
// either a single-property index (hasPartition=false) or a composite
// (partition_prop, range_prop) index (hasPartition=true).
func (indexes PropertyIndexes) VisitRangeContext(
	ctx context.Context,
	definition PropertyIndexDefinition,
	partitionValue any,
	hasPartition bool,
	opts PropertyRangeOptions,
	charge func() error,
	visit func(uint64) error,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if visit == nil {
		return false, errors.New("store: nil property-index range visitor")
	}
	data, ok := indexes.definitions[definition]
	if !ok {
		return false, nil
	}
	if definition.SecondaryProperty != "" && !hasPartition {
		return true, errors.New("store: composite property index requires partition value")
	}
	var partPrefix []byte
	if definition.SecondaryProperty != "" {
		enc, valid := EncodeSortablePropertyValue(partitionValue)
		if !valid {
			return true, nil
		}
		partPrefix = enc
	}
	if indexes.page != nil {
		return true, indexes.page.visitRange(ctx, definition, partPrefix, opts, indexes.rangeAdded[definition], indexes.rangeRemoved[definition], charge, visit)
	}
	start, end, valid := propertyRangeKeyBounds(partPrefix, opts)
	if !valid {
		return true, nil
	}
	startStr := string(start)
	endStr := string(end)
	hasEnd := end != nil
	type entry struct {
		key string
		id  uint64
	}
	var matched []entry
	for k, posting := range data.rangeValues {
		if k < startStr || (hasEnd && k >= endStr) {
			continue
		}
		for id := range posting.all() {
			matched = append(matched, entry{key: k, id: id})
		}
	}
	slices.SortFunc(matched, func(a, b entry) int {
		if cmp := strings.Compare(a.key, b.key); cmp != 0 {
			if opts.Descending {
				return -cmp
			}
			return cmp
		}
		if a.id < b.id {
			if opts.Descending {
				return 1
			}
			return -1
		}
		if a.id > b.id {
			if opts.Descending {
				return -1
			}
			return 1
		}
		return 0
	})
	var emitted uint
	for _, item := range matched {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if charge != nil {
			if err := charge(); err != nil {
				return true, err
			}
		}
		if err := visit(item.id); err != nil {
			if err == io.EOF {
				return true, nil
			}
			return true, err
		}
		emitted++
		if opts.Limit > 0 && emitted >= opts.Limit {
			return true, nil
		}
	}
	return true, nil
}

func (backend pagePropertyBackend) putRangeKey(definition PropertyIndexDefinition, encodedValue []byte, id uint64) error {
	defHash := pagePropertyDefinitionHash(definition)
	key := make([]byte, 0, len(defHash)+len(encodedValue)+8)
	key = append(key, defHash...)
	key = append(key, encodedValue...)
	key = append(key, pageID(id)...)
	return backend.graph.Tx.Put(pagePropertyRangeBucket(backend.node), key, []byte{})
}

func (backend pagePropertyBackend) removeRangeKey(definition PropertyIndexDefinition, encodedValue []byte, id uint64) error {
	defHash := pagePropertyDefinitionHash(definition)
	key := make([]byte, 0, len(defHash)+len(encodedValue)+8)
	key = append(key, defHash...)
	key = append(key, encodedValue...)
	key = append(key, pageID(id)...)
	return backend.graph.Tx.Delete(pagePropertyRangeBucket(backend.node), key)
}

func (backend pagePropertyBackend) visitRange(
	ctx context.Context,
	definition PropertyIndexDefinition,
	partPrefix []byte,
	opts PropertyRangeOptions,
	rangeAdded, rangeRemoved map[string]propertyPosting,
	charge func() error,
	visit func(uint64) error,
) error {
	defHash := pagePropertyDefinitionHash(definition)
	basePrefix := make([]byte, 0, len(defHash)+len(partPrefix))
	basePrefix = append(basePrefix, defHash...)
	basePrefix = append(basePrefix, partPrefix...)
	start, end, valid := propertyRangeKeyBounds(basePrefix, opts)
	if !valid {
		return nil
	}

	// Collect matching uncommitted overlay additions in the requested order.
	type overlayEntry struct {
		fullKey []byte
		id      uint64
	}
	var addedList []overlayEntry
	for rk, posting := range rangeAdded {
		fullPrefix := make([]byte, 0, len(defHash)+len(rk)+8)
		fullPrefix = append(fullPrefix, defHash...)
		fullPrefix = append(fullPrefix, rk...)
		if bytes.Compare(fullPrefix, start) < 0 {
			// Check with max entity ID in case start has exact prefix match
			if !bytes.HasPrefix(start, fullPrefix) {
				continue
			}
		}
		if end != nil && bytes.Compare(fullPrefix, end) >= 0 {
			continue
		}
		for id := range posting.all() {
			fk := make([]byte, len(defHash)+len(rk)+8)
			copy(fk, defHash)
			copy(fk[len(defHash):], rk)
			binary.BigEndian.PutUint64(fk[len(defHash)+len(rk):], id)
			if bytes.Compare(fk, start) < 0 || (end != nil && bytes.Compare(fk, end) >= 0) {
				continue
			}
			addedList = append(addedList, overlayEntry{fullKey: fk, id: id})
		}
	}
	slices.SortFunc(addedList, func(a, b overlayEntry) int {
		cmp := bytes.Compare(a.fullKey, b.fullKey)
		if opts.Descending {
			return -cmp
		}
		return cmp
	})

	isRemoved := func(fullKey []byte, id uint64) bool {
		if len(rangeRemoved) == 0 {
			return false
		}
		rk := string(fullKey[len(defHash) : len(fullKey)-8])
		posting, ok := rangeRemoved[rk]
		return ok && posting.has(id)
	}

	var emitted uint
	addIdx := 0
	stopped := false
	emit := func(id uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if charge != nil {
			if err := charge(); err != nil {
				return err
			}
		}
		if err := visit(id); err != nil {
			if err == io.EOF {
				stopped = true
				return io.EOF
			}
			return err
		}
		emitted++
		if opts.Limit > 0 && emitted >= opts.Limit {
			stopped = true
			return io.EOF
		}
		return nil
	}

	bucket := pagePropertyRangeBucket(backend.node)
	onKey := func(fullKey []byte) error {
		if len(fullKey) < len(defHash)+9 {
			return errors.New("invalid page property range key")
		}
		id := binary.BigEndian.Uint64(fullKey[len(fullKey)-8:])
		if err := ValidateEntityID(id); err != nil {
			return err
		}
		for addIdx < len(addedList) {
			cmp := bytes.Compare(addedList[addIdx].fullKey, fullKey)
			if opts.Descending {
				cmp = -cmp
			}
			if cmp < 0 {
				if err := emit(addedList[addIdx].id); err != nil {
					return err
				}
				addIdx++
				continue
			}
			if cmp == 0 {
				addIdx++
			}
			break
		}
		if isRemoved(fullKey, id) {
			return nil
		}
		return emit(id)
	}

	var err error
	if opts.Descending {
		err = backend.graph.Tx.ScanKeysReverse(ctx, bucket, start, end, onKey)
	} else {
		err = backend.graph.Tx.ScanKeys(ctx, bucket, start, end, onKey)
	}
	if err != nil && err != io.EOF {
		return err
	}
	if stopped {
		return nil
	}
	for addIdx < len(addedList) {
		if err := emit(addedList[addIdx].id); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		addIdx++
	}
	return nil
}
