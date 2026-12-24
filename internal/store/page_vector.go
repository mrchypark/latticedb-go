package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strings"
	"sync"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

const maxNamespaceHashCache = 256

var (
	emptyNamespaceHash = sha256.Sum256(nil)
	namespaceHashMu    sync.RWMutex
	namespaceHashCache = make(map[string][sha256.Size]byte)
)

func namespaceHash(namespace string) [sha256.Size]byte {
	if namespace == "" {
		return emptyNamespaceHash
	}
	namespaceHashMu.RLock()
	h, ok := namespaceHashCache[namespace]
	namespaceHashMu.RUnlock()
	if ok {
		return h
	}
	h = sha256.Sum256([]byte(namespace))
	if len(namespace) <= 1024 {
		namespaceHashMu.Lock()
		if len(namespaceHashCache) >= maxNamespaceHashCache {
			clear(namespaceHashCache)
		}
		namespaceHashCache[strings.Clone(namespace)] = h
		namespaceHashMu.Unlock()
	}
	return h
}

const pageVectorBucket = "vector-hnsw"

// Older readers reject the tagged base instead of using obsolete links.
const pageVectorLinkedBase byte = 8
const pageVectorLinks byte = 6

// PageVectorIndex is a transaction-scoped HNSW view. Each lookup decodes one
// node record; no index-wide resident map is built.
type PageVectorIndex struct {
	Tx             *pagestore.Tx
	Namespace      string
	MaxRecordBytes uint64
	// BeforeWrite charges the maximum encoded record size before encoding or
	// staging it in the page transaction.
	BeforeWrite func(uint64) error
}

type PageVectorNode struct {
	Level     int
	Neighbors [][]uint64
	Vector    []float32
	Deleted   bool
}

type PageVectorMeta struct {
	EntryID      uint64
	LastID       uint64
	MaxLevel     int
	Count        uint64
	Mutations    uint64
	DeletedCount uint64
	M            uint16
	Dimensions   uint16
	Valid        bool
}

func (index PageVectorIndex) prefix() []byte {
	h := namespaceHash(index.Namespace)
	return h[:]
}

func (index PageVectorIndex) metaKey() []byte {
	h := namespaceHash(index.Namespace)
	key := make([]byte, 1+sha256.Size)
	key[0] = 0
	copy(key[1:], h[:])
	return key
}

func (index PageVectorIndex) key(id uint64) []byte {
	key := make([]byte, 1+sha256.Size+8)
	key[0] = 1
	hash := namespaceHash(index.Namespace)
	copy(key[1:], hash[:])
	binary.BigEndian.PutUint64(key[1+sha256.Size:], id)
	return key
}

func (index PageVectorIndex) Meta() (PageVectorMeta, error) {
	meta, _, err := index.MetaWithPresence()
	return meta, err
}

// MetaWithPresence distinguishes a missing metadata record from an empty index.
func (index PageVectorIndex) MetaWithPresence() (PageVectorMeta, bool, error) {
	data, err := index.Tx.GetBounded(pageVectorBucket, index.metaKey(), 256)
	if err != nil || data == nil {
		return PageVectorMeta{}, false, err
	}
	meta, err := decodePageVectorMeta(data)
	return meta, true, err
}

func decodePageVectorMeta(data []byte) (PageVectorMeta, error) {
	var result PageVectorMeta
	d, err := decodePageRecord(data, 4, 256)
	if err != nil {
		return result, err
	}
	result.EntryID = d.u()
	level := d.u()
	result.Count, result.Mutations = d.u(), d.u()
	result.LastID, result.DeletedCount = d.u(), d.u()
	m, dimensions := d.u(), d.u()
	valid := d.u()
	if d.err != nil {
		return PageVectorMeta{}, d.err
	}
	if level > 16 || m > math.MaxUint16 || dimensions > math.MaxUint16 || valid > 1 {
		return PageVectorMeta{}, errors.New("invalid page vector metadata integer")
	}
	result.MaxLevel, result.M, result.Dimensions, result.Valid = int(level), uint16(m), uint16(dimensions), valid == 1
	if err := d.finish(); err != nil {
		return PageVectorMeta{}, fmt.Errorf("decode page vector metadata: %w", err)
	}
	if (result.Count == 0 && (result.EntryID != 0 || result.MaxLevel != 0 || result.DeletedCount != 0)) || (result.Count != 0 && (result.EntryID == 0 || result.DeletedCount > result.Count)) || (result.Valid && (result.M < 2 || result.M > 64 || result.Dimensions == 0)) {
		return PageVectorMeta{}, errors.New("invalid page vector metadata")
	}
	return result, nil
}

func (index PageVectorIndex) HasMeta() (bool, error) {
	data, err := index.Tx.GetBounded(pageVectorBucket, index.metaKey(), 256)
	return data != nil, err
}

func (index PageVectorIndex) PutMeta(meta PageVectorMeta) error {
	if index.BeforeWrite != nil {
		if err := index.BeforeWrite(128); err != nil {
			return err
		}
	}
	data, err := encodePageRecord(4, func(e *binaryEncoder) {
		e.u(meta.EntryID)
		e.u(uint64(meta.MaxLevel))
		e.u(meta.Count)
		e.u(meta.Mutations)
		e.u(meta.LastID)
		e.u(meta.DeletedCount)
		e.u(uint64(meta.M))
		e.u(uint64(meta.Dimensions))
		if meta.Valid {
			e.u(1)
		} else {
			e.u(0)
		}
	})
	if err != nil {
		return err
	}
	return index.Tx.Put(pageVectorBucket, index.metaKey(), data)
}

func (index PageVectorIndex) Get(id uint64) (*PageVectorNode, error) {
	maxBytes := index.MaxRecordBytes
	if maxBytes == 0 {
		maxBytes = 1 << 20
	}
	return index.GetBounded(id, maxBytes)
}

func (index PageVectorIndex) GetBounded(id uint64, maxBytes uint64) (*PageVectorNode, error) {
	if maxBytes < 3 {
		return nil, errors.New("page vector record exceeds read budget")
	}
	rawLimit := maxBytes / 3
	var result *PageVectorNode
	key := index.key(id)
	var linksKey [1 + sha256.Size + 8]byte
	copy(linksKey[:], key)
	linksKey[0] = 2
	err := index.Tx.ReadPairBounded(pageVectorBucket, key, linksKey[:], rawLimit, func(data, links []byte) error {
		if data == nil {
			return errors.New("missing page vector base")
		}
		if len(data) < 2 || data[1] != pageVectorLinkedBase {
			if links != nil {
				return errors.New("unexpected page vector links")
			}
			var err error
			result, err = decodePageVectorNode(data, id, rawLimit)
			return err
		}
		if links == nil {
			return errors.New("missing page vector links")
		}
		vector, err := decodePageVectorBase(data, id, rawLimit)
		if err != nil {
			return err
		}
		d, err := decodePageRecord(links, pageVectorLinks, rawLimit-uint64(len(data)))
		if err != nil {
			return err
		}
		if d.u() != 18 || d.u() != id || d.err != nil {
			return errors.New("invalid page vector links identity")
		}
		result, err = decodePageVectorHeader(d, rawLimit)
		if err != nil {
			return err
		}
		if err := d.finish(); err != nil {
			return err
		}
		result.Vector = vector
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func decodePageVectorHeader(d *binaryDecoder, rawLimit uint64) (*PageVectorNode, error) {
	level := d.u()
	deleted := d.u()
	if d.err != nil {
		return nil, d.err
	}
	if level > 16 || deleted > 1 {
		return nil, errors.New("invalid page vector node header")
	}
	countEncoded := d.u()
	if countEncoded == 0 || countEncoded-1 != level+1 {
		return nil, errors.New("invalid page vector level count")
	}
	count := int(countEncoded - 1)
	// Bound slice-header allocation independently from encoded payload bytes.
	if uint64(count)*24 > rawLimit {
		return nil, pagestore.ErrValueTooLarge
	}
	n := &PageVectorNode{Level: int(level), Deleted: deleted == 1, Neighbors: make([][]uint64, count)}
	maxNeighbors := 128
	for i := range n.Neighbors {
		encoded := d.u()
		if d.err != nil {
			return nil, d.err
		}
		if encoded > uint64(maxNeighbors+1) {
			return nil, fmt.Errorf("page vector degree exceeds limit: encoded=%d", encoded)
		}
		degree := 0
		if encoded > 0 {
			degree = int(encoded - 1)
		}
		neighbors := make([]uint64, degree)
		for j := range neighbors {
			neighbors[j] = d.u()
			if d.err != nil {
				return nil, d.err
			}
			if neighbors[j] == 0 {
				return nil, errors.New("invalid page vector neighbor id")
			}
		}
		n.Neighbors[i] = neighbors
	}
	return n, nil
}

func decodePageVectorNode(data []byte, id, rawLimit uint64) (*PageVectorNode, error) {
	d, err := decodePageRecord(data, 5, rawLimit)
	if err != nil {
		return nil, err
	}
	n, err := decodePageVectorHeader(d, rawLimit)
	if err != nil {
		return nil, err
	}
	n.Vector, err = decodePageVectorValues(d, rawLimit)
	if err != nil {
		return nil, fmt.Errorf("decode page vector node %d: %w", id, err)
	}
	return n, nil
}

func decodePageVectorValues(d *binaryDecoder, rawLimit uint64) ([]float32, error) {
	dimensionsEncoded := d.u()
	if d.err != nil {
		return nil, d.err
	}
	if dimensionsEncoded == 0 || dimensionsEncoded-1 == 0 || dimensionsEncoded-1 > math.MaxUint16 {
		return nil, errors.New("invalid page vector dimensions")
	}
	dimensions := int(dimensionsEncoded - 1)
	if uint64(dimensions)*4 > rawLimit {
		return nil, pagestore.ErrValueTooLarge
	}
	vector := make([]float32, dimensions)
	for i := range vector {
		value := d.u()
		if d.err != nil {
			return nil, d.err
		}
		if value > math.MaxUint32 {
			return nil, errors.New("invalid page vector float encoding")
		}
		vector[i] = math.Float32frombits(uint32(value))
		if math.IsNaN(float64(vector[i])) || math.IsInf(float64(vector[i]), 0) {
			return nil, errors.New("non-finite page vector value")
		}
	}
	if err := d.finish(); err != nil {
		return nil, err
	}
	return vector, nil
}

func (index PageVectorIndex) Put(id uint64, node *PageVectorNode) error {
	if node == nil || node.Level < 0 || node.Level >= 17 || node.Level+1 != len(node.Neighbors) {
		return errors.New("invalid page vector node")
	}
	if len(node.Vector) > math.MaxUint16 || len(node.Neighbors) > 17 {
		return errors.New("page vector node exceeds encoding limits")
	}
	encodedBytes := 6 + uvarintBytes(uint64(node.Level)) + 1 + uvarintBytes(uint64(len(node.Neighbors)+1)) + uvarintBytes(uint64(len(node.Vector)+1))
	for _, value := range node.Vector {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return errors.New("non-finite page vector value")
		}
		encodedBytes += uvarintBytes(uint64(math.Float32bits(value)))
	}
	maxBytes := uint64(128 + 5*len(node.Vector) + 10*len(node.Neighbors))
	for _, neighbors := range node.Neighbors {
		if len(neighbors) > 128 {
			return errors.New("page vector degree exceeds limit")
		}
		maxBytes += uint64(10 + 10*len(neighbors))
		encodedBytes += uvarintBytes(uint64(len(neighbors) + 1))
		for _, id := range neighbors {
			encodedBytes += uvarintBytes(id)
		}
	}
	if index.BeforeWrite != nil {
		if err := index.BeforeWrite(maxBytes); err != nil {
			return err
		}
	}
	data, err := encodePageRecordCapacity(5, (&PageGraph{}).recordLimit(), encodedBytes, func(e *binaryEncoder) {
		e.u(uint64(node.Level))
		if node.Deleted {
			e.u(1)
		} else {
			e.u(0)
		}
		e.u(uint64(len(node.Neighbors)) + 1)
		for _, neighbors := range node.Neighbors {
			e.ids(neighbors)
		}
		e.u(uint64(len(node.Vector)) + 1)
		for _, value := range node.Vector {
			e.u(uint64(math.Float32bits(value)))
		}
	})
	if err != nil {
		return err
	}
	if err := index.Tx.PutOwned(pageVectorBucket, index.key(id), data); err != nil {
		return err
	}
	return index.Tx.Delete(pageVectorBucket, index.linksKey(id))
}

func uvarintBytes(value uint64) int { return (bits.Len64(value|1) + 6) / 7 }

func (index PageVectorIndex) Delete(id uint64) error {
	if index.BeforeWrite != nil {
		if err := index.BeforeWrite(128); err != nil {
			return err
		}
	}
	if err := index.Tx.Delete(pageVectorBucket, index.key(id)); err != nil {
		return err
	}
	return index.Tx.Delete(pageVectorBucket, index.linksKey(id))
}

func (index PageVectorIndex) Visit(ctx context.Context, visit func(uint64, *PageVectorNode) error) error {
	return index.VisitIDs(ctx, func(id uint64) error {
		node, err := index.Get(id)
		if err != nil {
			return err
		}
		if node == nil {
			return errors.New("missing page vector record")
		}
		return visit(id, node)
	})
}

func (index PageVectorIndex) VisitIDs(ctx context.Context, visit func(uint64) error) error {
	start := append([]byte{1}, index.prefix()...)
	end := pagePrefixEnd(start)
	return index.Tx.ScanKeys(ctx, pageVectorBucket, start, end, func(key []byte) error {
		if len(key) != 1+sha256.Size+8 || key[0] != 1 {
			return errors.New("invalid page vector key")
		}
		id := binary.BigEndian.Uint64(key[1+sha256.Size:])
		return visit(id)
	})
}

func (index PageVectorIndex) DeleteAll(ctx context.Context, visit func() error) error {
	return index.VisitIDs(ctx, func(id uint64) error {
		if visit != nil {
			if err := visit(); err != nil {
				return err
			}
		}
		return index.Delete(id)
	})
}

// InvalidatePageVectorIndexesExcept marks every persisted namespace except the
// supplied names invalid. Only metadata records are scanned; node records stay on disk.
type PageVectorInvalidationBudget struct {
	Work         func(uint64) error
	ReserveBytes func(uint64) error
	ReleaseBytes func(uint64)
	StageBytes   func(uint64) error
}

func InvalidatePageVectorIndexesExceptBudget(ctx context.Context, tx *pagestore.Tx, active []string, budget *PageVectorInvalidationBudget) error {
	keep := make(map[[sha256.Size]byte]struct{}, len(active))
	for _, name := range active {
		keep[sha256.Sum256([]byte(name))] = struct{}{}
	}
	return tx.ScanKeys(ctx, pageVectorBucket, []byte{0}, []byte{1}, func(key []byte) error {
		if budget != nil && budget.Work != nil {
			if err := budget.Work(1); err != nil {
				return err
			}
		}
		if len(key) != 1+sha256.Size || key[0] != 0 {
			return errors.New("invalid page vector metadata key")
		}
		var hash [sha256.Size]byte
		copy(hash[:], key[1:])
		if _, ok := keep[hash]; ok {
			return nil
		}
		if budget != nil && budget.ReserveBytes != nil {
			if err := budget.ReserveBytes(256); err != nil {
				return err
			}
			if budget.ReleaseBytes != nil {
				defer budget.ReleaseBytes(256)
			}
		}
		data, err := tx.GetBounded(pageVectorBucket, key, 256)
		if err != nil {
			return err
		}
		if data == nil {
			return nil
		}
		meta, err := decodePageVectorMeta(data)
		if err != nil {
			return err
		}
		if !meta.Valid {
			return nil
		}
		if budget != nil && budget.StageBytes != nil {
			if err := budget.StageBytes(128); err != nil {
				return err
			}
		}
		encoded, err := encodePageRecord(4, func(e *binaryEncoder) {
			e.u(meta.EntryID)
			e.u(uint64(meta.MaxLevel))
			e.u(meta.Count)
			e.u(meta.Mutations)
			e.u(meta.LastID)
			e.u(meta.DeletedCount)
			e.u(uint64(meta.M))
			e.u(uint64(meta.Dimensions))
			e.u(0)
		})
		if err != nil {
			return err
		}
		return tx.Put(pageVectorBucket, key, encoded)
	})
}

func decodePageVectorBase(data []byte, id, rawLimit uint64) ([]float32, error) {
	data, err := decodePageRecordPayload(data, pageVectorLinkedBase, rawLimit)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || data[0] != 17 {
		return nil, errors.New("invalid page vector base tag")
	}
	storedID, n := binary.Uvarint(data[1:])
	if n <= 0 || storedID != id {
		return nil, errors.New("invalid page vector base identity")
	}
	data = data[1+n:]
	encoded, n := binary.Uvarint(data)
	if n <= 0 || encoded <= 1 || encoded-1 > math.MaxUint16 {
		return nil, errors.New("invalid page vector dimensions")
	}
	data = data[n:]
	dimensions := int(encoded - 1)
	if uint64(dimensions)*4 > rawLimit {
		return nil, pagestore.ErrValueTooLarge
	}
	if len(data) != dimensions*4 {
		return nil, errors.New("invalid page vector payload size")
	}
	vector := make([]float32, dimensions)
	for i := range vector {
		bits := binary.LittleEndian.Uint32(data[i*4:])
		if bits&0x7f800000 == 0x7f800000 {
			return nil, errors.New("non-finite page vector value")
		}
		vector[i] = math.Float32frombits(bits)
	}
	return vector, nil
}
