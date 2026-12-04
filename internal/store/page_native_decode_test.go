package store

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"reflect"
	"strconv"
	"testing"
)

func TestNativePageRecordWireBoundaryParity(t *testing.T) {
	nested := persistedValue{Kind: "int", Int: 7}
	for range maxValueDepth {
		nested = persistedValue{Kind: "map", Map: map[string]persistedValue{"x": nested}}
	}
	for name, properties := range map[string]map[string]persistedValue{
		"empty properties":       {},
		"wire empty collections": {"bytes": {Kind: "bytes", Bytes: []byte{}}, "vector": {Kind: "vector", Vector: []float32{}}},
		"maximum map depth":      {"nested": nested},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := encodePageRecord(pageNodeRecord, func(e *binaryEncoder) { e.node(persistedNode{ID: 1, Properties: properties}) })
			if err != nil {
				t.Fatal(err)
			}
			old, err := decodeLegacyPageNode(data, 1, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodePageNode(data, 1, 1<<20)
			if err != nil || !reflect.DeepEqual(got, old) {
				t.Fatalf("native=%#v legacy=%#v err=%v", got, old, err)
			}
		})
	}
}

func FuzzNativePageRecordParity(f *testing.F) {
	data, err := encodePageNode(&NodeRecord{ID: 1, Properties: PropertiesFromMap(map[string]any{"key": []any{int64(7), "value", map[string]any{"child": true}}})})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 6 || len(data) > 1<<16 {
			return
		}
		data = append([]byte(nil), data...)
		data[0], data[1] = pageRecordVersion, pageNodeRecord
		binary.BigEndian.PutUint32(data[2:6], crc32.ChecksumIEEE(data[6:]))
		old, oldErr := decodeLegacyPageNode(data, 1, 1<<16)
		got, err := decodePageNode(data, 1, 1<<16)
		if (err == nil) != (oldErr == nil) || err == nil && !reflect.DeepEqual(got, old) {
			t.Fatalf("native=%#v err=%v legacy=%#v err=%v", got, err, old, oldErr)
		}
		topology, topologyErr := decodePageNodeTopologyAdmitted(data, 1, 1<<16, nil)
		if (topologyErr == nil) != (err == nil) || topologyErr == nil && (topology.ID != got.ID || !reflect.DeepEqual(topology.Labels, got.Labels) || topology.Properties.Len() != 0) {
			t.Fatalf("topology=%#v err=%v full=%#v err=%v", topology, topologyErr, got, err)
		}
	})
}

// These helpers retain the former page-record path as a differential oracle.
// Production must not call them: the purpose of the native path is to avoid
// allocating persistedNode/persistedEdge and their property-value tree.
func decodeLegacyPageNode(data []byte, id, maxBytes uint64) (*NodeRecord, error) {
	d, err := decodePageRecord(data, pageNodeRecord, maxBytes)
	if err != nil {
		return nil, err
	}
	node := d.node()
	if err := d.finish(); err != nil {
		return nil, err
	}
	if node.ID != id {
		return nil, errors.New("page node key does not match record")
	}
	if err := ValidateEntityID(id); err != nil {
		return nil, err
	}
	if err := ValidateCreateLabels(node.Labels); err != nil {
		return nil, err
	}
	properties, err := decodePropertyStorage(node.Properties)
	if err != nil {
		return nil, err
	}
	return &NodeRecord{ID: id, Labels: node.Labels, Properties: properties}, nil
}

func decodeLegacyPageEdge(data []byte, id, maxBytes uint64) (*EdgeRecord, error) {
	d, err := decodePageRecord(data, pageEdgeRecord, maxBytes)
	if err != nil {
		return nil, err
	}
	edge := d.edge()
	if err := d.finish(); err != nil {
		return nil, err
	}
	if edge.ID != id {
		return nil, errors.New("page edge key does not match record")
	}
	for _, entityID := range []uint64{edge.ID, edge.SourceID, edge.TargetID} {
		if err := ValidateEntityID(entityID); err != nil {
			return nil, err
		}
	}
	if err := ValidateEdgeType(edge.Type); err != nil {
		return nil, err
	}
	properties, err := decodePropertyStorage(edge.Properties)
	if err != nil {
		return nil, err
	}
	return &EdgeRecord{ID: id, SourceID: edge.SourceID, TargetID: edge.TargetID, Type: edge.Type, Properties: properties}, nil
}

func TestNativePageRecordDecodeMatchesLegacyNestedValues(t *testing.T) {
	properties := PropertiesFromMap(map[string]any{
		"null": nil, "bool": true, "int": int64(-42), "float": 1.5,
		"string": "한글", "bytes": []byte{0, 1, 2}, "vector": []float32{1, -2.5},
		"list": []any{nil, "nested", []byte{3}, map[string]any{"inside": []any{int64(7), false}}},
		"map":  map[string]any{"leaf": "value", "vector": []float32{3}},
	})
	nodeData, err := encodePageNode(&NodeRecord{ID: 7, Labels: []string{"Person", "한국"}, Properties: properties})
	if err != nil {
		t.Fatal(err)
	}
	edgeData, err := encodePageEdge(&EdgeRecord{ID: 9, SourceID: 7, TargetID: 8, Type: "연결", Properties: properties})
	if err != nil {
		t.Fatal(err)
	}
	legacyNode, err := decodeLegacyPageNode(nodeData, 7, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	nativeNode, err := decodePageNode(nodeData, 7, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(nativeNode, legacyNode) {
		t.Fatalf("native node differs\nnative=%#v\nlegacy=%#v", nativeNode, legacyNode)
	}
	legacyEdge, err := decodeLegacyPageEdge(edgeData, 9, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	nativeEdge, err := decodePageEdge(edgeData, 9, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(nativeEdge, legacyEdge) {
		t.Fatalf("native edge differs\nnative=%#v\nlegacy=%#v", nativeEdge, legacyEdge)
	}
}

func TestNativePageRecordDecodePreservesNilContainerNormalization(t *testing.T) {
	data, err := encodePageNode(&NodeRecord{ID: 1, Properties: PropertiesFromMap(map[string]any{
		"bytes": []byte(nil), "vector": []float32(nil), "list": []any(nil),
		"map": map[string]any(nil), "empty-bytes": []byte{}, "empty-vector": []float32{},
	})})
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := decodeLegacyPageNode(data, 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	native, err := decodePageNode(data, 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(native, legacy) {
		t.Fatalf("native nil normalization differs\\nnative=%#v\\nlegacy=%#v", native, legacy)
	}
}

func TestNativePageRecordDecodeMatchesLegacyEncodedEmptyByteAndVector(t *testing.T) {
	data, err := encodePageRecord(pageNodeRecord, func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(3)
		e.str("bytes")
		e.tag(binaryBytesValue)
		e.u(1) // present empty bytes
		e.str("vector")
		e.tag(binaryVectorValue)
		e.u(1) // present empty vector
	})
	if err != nil {
		t.Fatal(err)
	}
	legacy, legacyErr := decodeLegacyPageNode(data, 1, 1<<20)
	native, nativeErr := decodePageNode(data, 1, 1<<20)
	if legacyErr != nil || nativeErr != nil || !reflect.DeepEqual(native, legacy) {
		t.Fatalf("legacy=%#v err=%v native=%#v err=%v", legacy, legacyErr, native, nativeErr)
	}
}

func TestNativePageRecordDecodeMatchesLegacyNestedMapDepth(t *testing.T) {
	for _, maps := range []int{maxValueDepth, maxValueDepth + 1} {
		t.Run("maps="+strconv.Itoa(maps), func(t *testing.T) {
			data, err := encodePageRecord(pageNodeRecord, func(e *binaryEncoder) {
				e.u(1)
				e.strings(nil)
				e.u(2)
				e.str("value")
				for range maps {
					e.tag(binaryMapValue)
					e.u(2)
					e.str("next")
				}
				e.tag(binaryNullValue)
			})
			if err != nil {
				t.Fatal(err)
			}
			legacy, legacyErr := decodeLegacyPageNode(data, 1, 1<<20)
			native, nativeErr := decodePageNode(data, 1, 1<<20)
			if (legacyErr == nil) != (nativeErr == nil) || legacyErr == nil && !reflect.DeepEqual(native, legacy) {
				t.Fatalf("legacy=%#v err=%v native=%#v err=%v", legacy, legacyErr, native, nativeErr)
			}
		})
	}
}

func TestNativePageRecordDecodeRejectsLegacyMalformedInputs(t *testing.T) {
	data, err := encodePageNode(&NodeRecord{ID: 1, Labels: []string{"N"}, Properties: PropertiesFromMap(map[string]any{"value": "ok"})})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"truncated":    data[:len(data)-1],
		"checksum":     append([]byte(nil), data[:len(data)-1]...),
		"key mismatch": append([]byte(nil), data...),
	}
	cases["checksum"][2] ^= 1
	for name, malformed := range cases {
		t.Run(name, func(t *testing.T) {
			legacy, legacyErr := decodeLegacyPageNode(malformed, 1, 1<<20)
			native, nativeErr := decodePageNode(malformed, 1, 1<<20)
			if (legacyErr == nil) != (nativeErr == nil) {
				t.Fatalf("legacy err=%v native err=%v legacy=%#v native=%#v", legacyErr, nativeErr, legacy, native)
			}
		})
	}
	if _, err := decodePageNode(data, 2, 1<<20); err == nil {
		t.Fatal("key mismatch accepted")
	}
}

func TestNativePageRecordDecodeMatchesLegacyMalformedPayloads(t *testing.T) {
	validString := func(e *binaryEncoder) { e.tag(binaryStringValue); e.str("value") }
	invalidUTF8 := func(e *binaryEncoder) {
		e.tag(binaryStringValue)
		e.u(1)
		e.write([]byte{0xff})
	}
	cases := map[string]func(*binaryEncoder){
		"duplicate keys": func(e *binaryEncoder) {
			e.u(1)
			e.strings(nil)
			e.u(3)
			e.str("same")
			validString(e)
			e.str("same")
			validString(e)
		},
		"invalid UTF-8 key": func(e *binaryEncoder) {
			e.u(1)
			e.strings(nil)
			e.u(2)
			e.u(1)
			e.write([]byte{0xff})
			validString(e)
		},
		"invalid UTF-8 nested string": func(e *binaryEncoder) {
			e.u(1)
			e.strings(nil)
			e.u(2)
			e.str("value")
			invalidUTF8(e)
		},
		"unknown nested tag": func(e *binaryEncoder) {
			e.u(1)
			e.strings(nil)
			e.u(2)
			e.str("value")
			e.tag(255)
		},
	}
	for name, encode := range cases {
		t.Run(name, func(t *testing.T) {
			data, err := encodePageRecord(pageNodeRecord, encode)
			if err != nil {
				t.Fatal(err)
			}
			legacy, legacyErr := decodeLegacyPageNode(data, 1, 1<<20)
			native, nativeErr := decodePageNode(data, 1, 1<<20)
			if (legacyErr == nil) != (nativeErr == nil) {
				t.Fatalf("legacy err=%v native err=%v legacy=%#v native=%#v", legacyErr, nativeErr, legacy, native)
			}
		})
	}
}

func TestNativePageRecordDecodeAdmitsBeforeNativeContainerAllocation(t *testing.T) {
	data, err := encodePageNode(&NodeRecord{ID: 1, Properties: PropertiesFromMap(map[string]any{
		"list": []any{int64(1), int64(2), int64(3)},
	})})
	if err != nil {
		t.Fatal(err)
	}
	admissions := 0
	_, err = decodePageNodeAdmitted(data, 1, 1<<20, func(uint64) error {
		admissions++
		return errors.New("admission stopped")
	})
	if err == nil || admissions == 0 {
		t.Fatalf("err=%v admissions=%d", err, admissions)
	}
}
