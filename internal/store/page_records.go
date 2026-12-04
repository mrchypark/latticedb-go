package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// Page records use the existing typed value encoding, with a record-local
// checksum so a damaged record cannot turn into a successful missing lookup.
const pageRecordVersion = 1
const pageNodeRecord = 1
const pageEdgeRecord = 2

func encodePageRecord(kind byte, encode func(*binaryEncoder)) ([]byte, error) {
	return encodePageRecordBounded(kind, (&PageGraph{}).recordLimit(), encode)
}

func encodePageRecordBounded(kind byte, maxBytes uint64, encode func(*binaryEncoder)) ([]byte, error) {
	return encodePageRecordCapacity(kind, maxBytes, 0, encode)
}

func encodePageRecordCapacity(kind byte, maxBytes uint64, capacity int, encode func(*binaryEncoder)) ([]byte, error) {
	var output bytes.Buffer
	output.Grow(min(capacity, int(min(maxBytes, uint64(^uint(0)>>1)))))
	output.Write([]byte{pageRecordVersion, kind, 0, 0, 0, 0})
	encoder := binaryEncoder{out: &output, allocationLimit: multiplySaturated(maxBytes, 2)}
	encode(&encoder)
	if encoder.err != nil {
		return nil, encoder.err
	}
	data := output.Bytes()
	if uint64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: page record exceeds limit", ErrLoadResourceLimit)
	}
	binary.BigEndian.PutUint32(data[2:6], crc32.ChecksumIEEE(data[6:]))
	return data, nil
}

func decodePageRecord(data []byte, kind byte, maxBytes uint64) (*binaryDecoder, error) {
	payload, err := decodePageRecordPayload(data, kind, maxBytes)
	if err != nil {
		return nil, err
	}
	return newBinaryDecoderBytes(payload, maxBytes), nil
}

func decodePageRecordPayload(data []byte, kind byte, maxBytes uint64) ([]byte, error) {
	if uint64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: page record exceeds limit", ErrLoadResourceLimit)
	}
	if len(data) < 6 || data[0] != pageRecordVersion || data[1] != kind {
		return nil, errors.New("invalid page record header")
	}
	if binary.BigEndian.Uint32(data[2:6]) != crc32.ChecksumIEEE(data[6:]) {
		return nil, errors.New("page record checksum mismatch")
	}
	return data[6:], nil
}

func encodePageNode(node *NodeRecord) ([]byte, error) {
	return encodePageNodeBounded(node, (&PageGraph{}).recordLimit())
}
func encodePageNodeBounded(node *NodeRecord, maxBytes uint64) ([]byte, error) {
	if node == nil {
		return nil, errors.New("nil page node")
	}
	if err := ValidateEntityID(node.ID); err != nil {
		return nil, err
	}
	if err := ValidateCreateLabels(node.Labels); err != nil {
		return nil, err
	}
	properties, err := encodePropertyStorage(node.Properties)
	if err != nil {
		return nil, err
	}
	return encodePageRecordBounded(pageNodeRecord, maxBytes, func(e *binaryEncoder) {
		e.node(persistedNode{ID: node.ID, Labels: node.Labels, Properties: properties})
	})
}

func decodePageNode(data []byte, id, maxBytes uint64) (*NodeRecord, error) {
	return decodePageNodeAdmitted(data, id, maxBytes, nil)
}

func decodePageNodeAdmitted(data []byte, id, maxBytes uint64, admit func(uint64) error) (*NodeRecord, error) {
	return decodePageNodeWithMode(data, id, maxBytes, admit, true)
}

// decodePageNodeTopologyAdmitted validates the complete node wire record but
// publishes only topology fields. Its admission trace matches full decoding.
func decodePageNodeTopologyAdmitted(data []byte, id, maxBytes uint64, admit func(uint64) error) (*NodeRecord, error) {
	return decodePageNodeWithMode(data, id, maxBytes, admit, false)
}

func decodePageNodeWithMode(data []byte, id, maxBytes uint64, admit func(uint64) error, materialize bool) (*NodeRecord, error) {
	d, err := decodePageRecord(data, pageNodeRecord, maxBytes)
	if err != nil {
		return nil, err
	}
	d.admitAllocation = admit
	node := decodeNativePageNode(d, materialize)
	if err := d.finish(); err != nil {
		return nil, fmt.Errorf("decode page record: %w", err)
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
	return node, nil
}

func encodePageEdge(edge *EdgeRecord) ([]byte, error) {
	return encodePageEdgeBounded(edge, (&PageGraph{}).recordLimit())
}
func encodePageEdgeBounded(edge *EdgeRecord, maxBytes uint64) ([]byte, error) {
	if edge == nil {
		return nil, errors.New("nil page edge")
	}
	for _, id := range []uint64{edge.ID, edge.SourceID, edge.TargetID} {
		if err := ValidateEntityID(id); err != nil {
			return nil, err
		}
	}
	if err := ValidateEdgeType(edge.Type); err != nil {
		return nil, err
	}
	properties, err := encodePropertyStorage(edge.Properties)
	if err != nil {
		return nil, err
	}
	return encodePageRecordBounded(pageEdgeRecord, maxBytes, func(e *binaryEncoder) {
		e.edge(persistedEdge{ID: edge.ID, SourceID: edge.SourceID, TargetID: edge.TargetID, Type: edge.Type, Properties: properties})
	})
}

func decodePageEdge(data []byte, id, maxBytes uint64) (*EdgeRecord, error) {
	return decodePageEdgeAdmitted(data, id, maxBytes, nil)
}

func decodePageEdgeAdmitted(data []byte, id, maxBytes uint64, admit func(uint64) error) (*EdgeRecord, error) {
	return decodePageEdgeWithMode(data, id, maxBytes, admit, true)
}

// decodePageEdgeTopologyAdmitted validates the complete edge wire record but
// publishes only topology fields. Its admission trace matches full decoding.
func decodePageEdgeTopologyAdmitted(data []byte, id, maxBytes uint64, admit func(uint64) error) (*EdgeRecord, error) {
	return decodePageEdgeWithMode(data, id, maxBytes, admit, false)
}

func decodePageEdgeWithMode(data []byte, id, maxBytes uint64, admit func(uint64) error, materialize bool) (*EdgeRecord, error) {
	d, err := decodePageRecord(data, pageEdgeRecord, maxBytes)
	if err != nil {
		return nil, err
	}
	d.admitAllocation = admit
	edge := decodeNativePageEdge(d, materialize)
	if err := d.finish(); err != nil {
		return nil, fmt.Errorf("decode page record: %w", err)
	}
	if edge.ID != id {
		return nil, errors.New("page edge key does not match record")
	}
	for _, id := range []uint64{edge.ID, edge.SourceID, edge.TargetID} {
		if err := ValidateEntityID(id); err != nil {
			return nil, err
		}
	}
	if err := ValidateEdgeType(edge.Type); err != nil {
		return nil, err
	}
	return edge, nil
}
