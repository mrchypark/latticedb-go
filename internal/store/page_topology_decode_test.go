package store

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func topologyAdmissions(decode func([]byte, uint64, uint64, func(uint64) error) (*NodeRecord, error), data []byte, id uint64) (*NodeRecord, []uint64, error) {
	var admitted []uint64
	record, err := decode(data, id, 1<<20, func(bytes uint64) error {
		admitted = append(admitted, bytes)
		return nil
	})
	return record, admitted, err
}

func TestPageNodeTopologyDecodeMatchesFullAdmissionAndOwnership(t *testing.T) {
	data, err := encodePageNode(&NodeRecord{ID: 7, Labels: []string{"Person"}, Properties: PropertiesFromMap(map[string]any{
		"text": "payload", "bytes": []byte{1, 2, 3}, "vector": []float32{1, 2},
		"list": []any{"nested", map[string]any{"key": "value"}},
	})})
	if err != nil {
		t.Fatal(err)
	}
	full, fullAdmissions, fullErr := topologyAdmissions(decodePageNodeAdmitted, data, 7)
	topology, topologyAdmissions, topologyErr := topologyAdmissions(decodePageNodeTopologyAdmitted, data, 7)
	if fullErr != nil || topologyErr != nil {
		t.Fatalf("full=%v topology=%v", fullErr, topologyErr)
	}
	if !reflect.DeepEqual(fullAdmissions, topologyAdmissions) {
		t.Fatalf("full admissions=%v topology admissions=%v", fullAdmissions, topologyAdmissions)
	}
	if topology.ID != full.ID || !reflect.DeepEqual(topology.Labels, full.Labels) || topology.Properties.Len() != 0 {
		t.Fatalf("topology=%#v full=%#v", topology, full)
	}
	data[bytes.Index(data, []byte("Person"))] = 'X'
	if topology.Labels[0] != "Person" {
		t.Fatalf("topology label borrowed raw input: %q", topology.Labels[0])
	}
}

func TestPageEdgeTopologyDecodeMatchesFullAdmissionAndOwnership(t *testing.T) {
	data, err := encodePageEdge(&EdgeRecord{ID: 9, SourceID: 7, TargetID: 8, Type: "REL", Properties: PropertiesFromMap(map[string]any{
		"text": "payload", "nested": []any{map[string]any{"key": []byte{1}}},
	})})
	if err != nil {
		t.Fatal(err)
	}
	var fullAdmissions, topologyAdmissions []uint64
	full, fullErr := decodePageEdgeAdmitted(data, 9, 1<<20, func(bytes uint64) error { fullAdmissions = append(fullAdmissions, bytes); return nil })
	topology, topologyErr := decodePageEdgeTopologyAdmitted(data, 9, 1<<20, func(bytes uint64) error { topologyAdmissions = append(topologyAdmissions, bytes); return nil })
	if fullErr != nil || topologyErr != nil || !reflect.DeepEqual(fullAdmissions, topologyAdmissions) {
		t.Fatalf("full=%v admissions=%v topology=%v admissions=%v", fullErr, fullAdmissions, topologyErr, topologyAdmissions)
	}
	if topology.ID != full.ID || topology.SourceID != full.SourceID || topology.TargetID != full.TargetID || topology.Type != full.Type || topology.Properties.Len() != 0 {
		t.Fatalf("topology=%#v full=%#v", topology, full)
	}
	index := bytes.Index(data, []byte("REL"))
	if index < 0 {
		t.Fatal("encoded edge type missing")
	}
	data[index] = 'X'
	if topology.Type != "REL" {
		t.Fatalf("topology type borrowed raw input: %q", topology.Type)
	}
}

func TestPageTopologyDecodeMatchesFullMalformedParity(t *testing.T) {
	invalidUTF8 := func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(2)
		e.str("value")
		e.tag(binaryMapValue)
		e.u(2)
		e.str("nested")
		e.tag(binaryStringValue)
		e.u(1)
		e.write([]byte{0xff})
	}
	duplicate := func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(3)
		e.str("same")
		e.tag(binaryStringValue)
		e.str("first")
		e.str("same")
		e.tag(binaryStringValue)
		e.str("second")
	}
	tooDeep := func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(2)
		e.str("value")
		for range maxValueDepth + 1 {
			e.tag(binaryMapValue)
			e.u(2)
			e.str("next")
		}
		e.tag(binaryNullValue)
	}
	emptyCollections := func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(5)
		e.str("bytes")
		e.tag(binaryBytesValue)
		e.u(1)
		e.str("vector")
		e.tag(binaryVectorValue)
		e.u(1)
		e.str("list")
		e.tag(binaryListValue)
		e.u(1)
		e.str("map")
		e.tag(binaryMapValue)
		e.u(1)
	}
	for name, encode := range map[string]func(*binaryEncoder){"nested invalid UTF-8": invalidUTF8, "duplicate key": duplicate, "maximum depth": tooDeep, "empty collections": emptyCollections} {
		t.Run(name, func(t *testing.T) {
			data, err := encodePageRecord(pageNodeRecord, encode)
			if err != nil {
				t.Fatal(err)
			}
			_, fullAdmissions, fullErr := topologyAdmissions(decodePageNodeAdmitted, data, 1)
			topology, topologyAdmissions, topologyErr := topologyAdmissions(decodePageNodeTopologyAdmitted, data, 1)
			if (fullErr == nil) != (topologyErr == nil) || !reflect.DeepEqual(fullAdmissions, topologyAdmissions) {
				t.Fatalf("full err=%v admissions=%v topology err=%v admissions=%v", fullErr, fullAdmissions, topologyErr, topologyAdmissions)
			}
			if topologyErr == nil && topology.Properties.Len() != 0 {
				t.Fatalf("topology retained properties: %#v", topology.Properties)
			}
		})
	}
}

func TestPageTopologyDecodePreservesCumulativePayloadByteLimit(t *testing.T) {
	text := strings.Repeat("x", maxValueBytes+1)
	limit := uint64(maxValueBytes + (1 << 20))
	data, err := encodePageRecordBounded(pageNodeRecord, limit, func(e *binaryEncoder) {
		e.u(1)
		e.strings(nil)
		e.u(2)
		e.str("payload")
		e.tag(binaryStringValue)
		e.str(text)
	})
	if err != nil {
		t.Fatal(err)
	}
	var fullAdmissions, topologyAdmissions []uint64
	_, fullErr := decodePageNodeAdmitted(data, 1, limit, func(bytes uint64) error {
		fullAdmissions = append(fullAdmissions, bytes)
		return nil
	})
	_, topologyErr := decodePageNodeTopologyAdmitted(data, 1, limit, func(bytes uint64) error {
		topologyAdmissions = append(topologyAdmissions, bytes)
		return nil
	})
	if !errors.Is(fullErr, ErrValueLimit) || !errors.Is(topologyErr, ErrValueLimit) || !reflect.DeepEqual(fullAdmissions, topologyAdmissions) {
		t.Fatalf("full err=%v admissions=%v topology err=%v admissions=%v", fullErr, fullAdmissions, topologyErr, topologyAdmissions)
	}
}

func TestPageTopologyDecodeChecksCRCBeforePayload(t *testing.T) {
	data, err := encodePageNode(&NodeRecord{ID: 1, Properties: PropertiesFromMap(map[string]any{"value": "ok"})})
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	_, err = decodePageNodeTopologyAdmitted(data, 1, 1<<20, nil)
	if err == nil || err.Error() != "page record checksum mismatch" {
		t.Fatalf("CRC error=%v", err)
	}
}
