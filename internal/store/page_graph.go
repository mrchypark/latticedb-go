package store

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

const (
	pageNodes     = "nodes"
	pageEdges     = "edges"
	pageOutgoing  = "outgoing"
	pageIncoming  = "incoming"
	pageLabels    = "labels"
	pageEdgeTypes = "edge-types"
)

const (
	pagePostingTypeTagBytes  = 8
	pagePostingCoveringBytes = 16
)

func pageStringCRC32(value string) uint32 {
	checksum := ^uint32(0)
	for index := 0; index < len(value); index++ {
		checksum = crc32.IEEETable[byte(checksum)^value[index]] ^ checksum>>8
	}
	return ^checksum
}

// PagePostingTypeHash returns the CRC stored in adjacency type tags. It does
// not allocate, so compiled query patterns can compute it once.
func PagePostingTypeHash(value string) uint32 { return pageStringCRC32(value) }

func pagePostingCoveringValue(kind string, oppositeID uint64, value *[pagePostingCoveringBytes]byte) {
	hash := pageStringCRC32(kind)
	binary.BigEndian.PutUint32(value[:4], hash)
	binary.BigEndian.PutUint64(value[4:12], oppositeID)
	binary.BigEndian.PutUint32(value[12:], crc32.ChecksumIEEE(value[:12]))
}

func parsePagePostingValue(value []byte) (hasType bool, kindHash uint32, oppositeID uint64, hasOpposite bool, err error) {
	switch len(value) {
	case 0:
		return false, 0, 0, false, nil
	case pagePostingTypeTagBytes:
		if binary.BigEndian.Uint32(value[4:]) != crc32.ChecksumIEEE(value[:4]) {
			return false, 0, 0, false, errors.New("invalid page posting type tag")
		}
		return true, binary.BigEndian.Uint32(value[:4]), 0, false, nil
	case pagePostingCoveringBytes:
		if binary.BigEndian.Uint32(value[12:]) != crc32.ChecksumIEEE(value[:12]) {
			return false, 0, 0, false, errors.New("invalid page posting type tag")
		}
		return true, binary.BigEndian.Uint32(value[:4]), binary.BigEndian.Uint64(value[4:12]), true, nil
	default:
		return false, 0, 0, false, errors.New("invalid page posting type tag")
	}
}

func pagePostingTypeMatches(value []byte, kindHash uint32) (bool, error) {
	hasType, storedHash, _, _, err := parsePagePostingValue(value)
	if err != nil {
		return false, err
	}
	if !hasType {
		return true, nil
	}
	return storedHash == kindHash, nil
}

// PageGraph is scoped to one storage transaction. It never caches the graph;
// returned records own their data and scans decode one record at a time.
type PageGraph struct {
	Tx                    *pagestore.Tx
	MaxRecordBytes        uint64
	SearchIndexesCurrent  bool
	nodePropIndexes       PropertyIndexes
	nodePropIndexesLoaded bool
	edgePropIndexes       PropertyIndexes
	edgePropIndexesLoaded bool
}

func pageID(id uint64) []byte { var key [8]byte; binary.BigEndian.PutUint64(key[:], id); return key[:] }
func pagePair(first, second uint64) []byte {
	key := make([]byte, 16)
	binary.BigEndian.PutUint64(key, first)
	binary.BigEndian.PutUint64(key[8:], second)
	return key
}
func pageStringPrefix(value string) []byte {
	key := make([]byte, 4+len(value))
	binary.BigEndian.PutUint32(key, uint32(len(value)))
	copy(key[4:], value)
	return key
}
func pageStringID(value string, id uint64) []byte {
	return append(pageStringPrefix(value), pageID(id)...)
}
func pagePrefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func (graph *PageGraph) recordLimit() uint64 {
	if graph.MaxRecordBytes != 0 {
		return graph.MaxRecordBytes
	}
	return maxValueBytes + 1<<20
}

func (graph *PageGraph) GetNode(id uint64) (*NodeRecord, error) {
	var node *NodeRecord
	err := visitDecodedPageRecord(graph, context.Background(), pageNodes, id, decodePageNodeAdmitted, func(record *NodeRecord, _ *pageReadScope, _ uint64) error {
		node = record
		return nil
	})
	return node, err
}
func (graph *PageGraph) GetEdge(id uint64) (*EdgeRecord, error) {
	var edge *EdgeRecord
	err := visitDecodedPageRecord(graph, context.Background(), pageEdges, id, decodePageEdgeAdmitted, func(record *EdgeRecord, _ *pageReadScope, _ uint64) error {
		edge = record
		if record != nil {
			recordPageEdgeDecoded()
		}
		return nil
	})
	return edge, err
}

// VisitNode holds admitted source storage until visit returns. A missing ID
// calls visit with nil, so maintenance can remove the old derived document.
func (graph *PageGraph) VisitNode(ctx context.Context, id uint64, visit func(*NodeRecord) error) error {
	return visitDecodedPageRecord(graph, ctx, pageNodes, id, decodePageNodeAdmitted, func(record *NodeRecord, _ *pageReadScope, _ uint64) error {
		return visit(record)
	})
}

// VisitEdge is the edge equivalent of VisitNode.
func (graph *PageGraph) VisitEdge(ctx context.Context, id uint64, visit func(*EdgeRecord) error) error {
	return visitDecodedPageRecord(graph, ctx, pageEdges, id, decodePageEdgeAdmitted, func(record *EdgeRecord, _ *pageReadScope, _ uint64) error {
		return visit(record)
	})
}

func (graph *PageGraph) VisitNodes(ctx context.Context, visit func(*NodeRecord) error) error {
	if pageReadBudgetFromContext(ctx) != nil {
		return scanDecodedPageRecords(graph, ctx, pageNodes, decodePageNodeAdmitted, visit)
	}
	return graph.Tx.Scan(ctx, pageNodes, nil, nil, func(key, value []byte) error {
		if len(key) != 8 {
			return errors.New("invalid page node key")
		}
		node, err := decodePageNode(value, binary.BigEndian.Uint64(key), graph.recordLimit())
		if err != nil {
			return err
		}
		return visit(node)
	})
}
func (graph *PageGraph) VisitEdges(ctx context.Context, visit func(*EdgeRecord) error) error {
	if pageReadBudgetFromContext(ctx) != nil {
		return scanDecodedPageRecords(graph, ctx, pageEdges, decodePageEdgeAdmitted, visit)
	}
	return graph.Tx.Scan(ctx, pageEdges, nil, nil, func(key, value []byte) error {
		if len(key) != 8 {
			return errors.New("invalid page edge key")
		}
		edge, err := decodePageEdge(value, binary.BigEndian.Uint64(key), graph.recordLimit())
		if err != nil {
			return err
		}
		return visit(edge)
	})
}
func (graph *PageGraph) visitIDs(ctx context.Context, bucket string, prefix []byte, visit func(uint64) error) error {
	return graph.Tx.ScanPairIDs(ctx, bucket, prefix, pagePrefixEnd(prefix), func(id uint64) error {
		if err := ValidateEntityID(id); err != nil {
			return err
		}
		return visit(id)
	})
}
func (graph *PageGraph) VisitLabel(ctx context.Context, label string, visit func(uint64) error) error {
	return graph.visitIDs(ctx, pageLabels, pageStringPrefix(label), visit)
}
func (graph *PageGraph) VisitEdgeType(ctx context.Context, kind string, visit func(uint64) error) error {
	return graph.visitIDs(ctx, pageEdgeTypes, pageStringPrefix(kind), visit)
}
func (graph *PageGraph) VisitOutgoing(ctx context.Context, id uint64, visit func(uint64) error) error {
	return graph.visitIDs(ctx, pageOutgoing, pageID(id), visit)
}
func (graph *PageGraph) VisitIncoming(ctx context.Context, id uint64, visit func(uint64) error) error {
	return graph.visitIDs(ctx, pageIncoming, pageID(id), visit)
}
func (graph *PageGraph) VisitOutgoingType(ctx context.Context, id uint64, kind string, visit func(uint64) error) error {
	return graph.VisitOutgoingTypeHash(ctx, id, kind, pageStringCRC32(kind), visit)
}
func (graph *PageGraph) VisitIncomingType(ctx context.Context, id uint64, kind string, visit func(uint64) error) error {
	return graph.VisitIncomingTypeHash(ctx, id, kind, pageStringCRC32(kind), visit)
}
func (graph *PageGraph) VisitOutgoingTypeHash(ctx context.Context, id uint64, kind string, kindHash uint32, visit func(uint64) error) error {
	return graph.visitTypedIDs(ctx, pageOutgoing, id, kind, kindHash, visit)
}
func (graph *PageGraph) VisitIncomingTypeHash(ctx context.Context, id uint64, kind string, kindHash uint32, visit func(uint64) error) error {
	return graph.visitTypedIDs(ctx, pageIncoming, id, kind, kindHash, visit)
}

// HasEdgeType checks membership in the edge-type index without decoding the
// full edge record or its properties.
func (graph *PageGraph) HasEdgeType(edgeID uint64, kind string) (bool, error) {
	return graph.Tx.Has(pageEdgeTypes, pageStringID(kind, edgeID))
}

func (graph *PageGraph) VisitOutgoingCovering(ctx context.Context, id uint64, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	return graph.visitCoveringIDs(ctx, pageOutgoing, id, visit)
}

func (graph *PageGraph) VisitIncomingCovering(ctx context.Context, id uint64, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	return graph.visitCoveringIDs(ctx, pageIncoming, id, visit)
}

func (graph *PageGraph) VisitOutgoingTypeHashCovering(ctx context.Context, id uint64, kind string, kindHash uint32, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	return graph.visitTypedCoveringIDs(ctx, pageOutgoing, id, kind, kindHash, visit)
}

func (graph *PageGraph) VisitIncomingTypeHashCovering(ctx context.Context, id uint64, kind string, kindHash uint32, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	return graph.visitTypedCoveringIDs(ctx, pageIncoming, id, kind, kindHash, visit)
}

func (graph *PageGraph) visitCoveringIDs(ctx context.Context, bucket string, id uint64, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	prefix := pageID(id)
	return graph.Tx.ScanPairIDsValue(ctx, bucket, prefix, pagePrefixEnd(prefix), func(edgeID uint64, value []byte) error {
		if err := ValidateEntityID(edgeID); err != nil {
			return err
		}
		_, _, oppositeID, hasOpposite, err := parsePagePostingValue(value)
		if err != nil {
			return err
		}
		if hasOpposite {
			if err := ValidateEntityID(oppositeID); err != nil {
				return err
			}
		}
		return visit(edgeID, oppositeID, hasOpposite)
	})
}

func (graph *PageGraph) visitTypedCoveringIDs(ctx context.Context, bucket string, id uint64, kind string, kindHash uint32, visit func(edgeID, oppositeID uint64, hasOpposite bool) error) error {
	prefix := pageID(id)
	budget := pageReadBudgetFromContext(ctx)
	var typeKeyScratch []byte
	var scratchBytes uint64
	defer func() {
		if budget != nil && scratchBytes != 0 {
			budget.ReleasePageRead(scratchBytes)
		}
	}()
	return graph.Tx.ScanPairIDsValue(ctx, bucket, prefix, pagePrefixEnd(prefix), func(edgeID uint64, value []byte) error {
		if budget != nil {
			if err := budget.ReservePageRead(1, 0); err != nil {
				return err
			}
		}
		if err := ValidateEntityID(edgeID); err != nil {
			return err
		}
		hasType, storedHash, oppositeID, hasOpposite, err := parsePagePostingValue(value)
		if err != nil {
			return err
		}
		matches := !hasType || storedHash == kindHash
		if !matches {
			if typeKeyScratch == nil {
				scratchBytes = uint64(4 + len(kind) + 8)
				if budget != nil {
					if err := budget.ReservePageRead(0, scratchBytes); err != nil {
						scratchBytes = 0
						return err
					}
				}
				typeKeyScratch = make([]byte, scratchBytes)
				binary.BigEndian.PutUint32(typeKeyScratch, uint32(len(kind)))
				copy(typeKeyScratch[4:], kind)
			}
			binary.BigEndian.PutUint64(typeKeyScratch[4+len(kind):], edgeID)
			indexed, err := graph.Tx.Has(pageEdgeTypes, typeKeyScratch)
			if err != nil {
				return err
			}
			if indexed {
				return errors.New("typed posting disagrees with edge type index")
			}
			recordTypedPosting(false)
			return nil
		}
		if hasOpposite {
			if err := ValidateEntityID(oppositeID); err != nil {
				return err
			}
		}
		recordTypedPosting(true)
		return visit(edgeID, oppositeID, hasOpposite)
	})
}
func (graph *PageGraph) visitTypedIDs(ctx context.Context, bucket string, id uint64, kind string, kindHash uint32, visit func(uint64) error) error {
	prefix := pageID(id)
	budget := pageReadBudgetFromContext(ctx)
	var typeKeyScratch []byte
	var scratchBytes uint64
	defer func() {
		if budget != nil && scratchBytes != 0 {
			budget.ReleasePageRead(scratchBytes)
		}
	}()
	return graph.Tx.ScanPairIDsValue(ctx, bucket, prefix, pagePrefixEnd(prefix), func(id uint64, value []byte) error {
		if budget != nil {
			if err := budget.ReservePageRead(1, 0); err != nil {
				return err
			}
		}
		if err := ValidateEntityID(id); err != nil {
			return err
		}
		matches, err := pagePostingTypeMatches(value, kindHash)
		if err != nil || !matches {
			if err != nil {
				return err
			}
			if typeKeyScratch == nil {
				scratchBytes = uint64(4 + len(kind) + 8)
				if budget != nil {
					if err := budget.ReservePageRead(0, scratchBytes); err != nil {
						scratchBytes = 0
						return err
					}
				}
				typeKeyScratch = make([]byte, scratchBytes)
				binary.BigEndian.PutUint32(typeKeyScratch, uint32(len(kind)))
				copy(typeKeyScratch[4:], kind)
			}
			binary.BigEndian.PutUint64(typeKeyScratch[4+len(kind):], id)
			indexed, err := graph.Tx.Has(pageEdgeTypes, typeKeyScratch)
			if err != nil {
				return err
			}
			if indexed {
				return errors.New("typed posting disagrees with edge type index")
			}
			recordTypedPosting(false)
			return nil
		}
		recordTypedPosting(true)
		return visit(id)
	})
}

// PutNode and PutEdge update their lookup entries in the same physical
// transaction. A caller must roll back the transaction after a write error.
func (graph *PageGraph) PutNode(node *NodeRecord) error {
	data, err := encodePageNodeBounded(node, graph.recordLimit())
	if err != nil {
		return err
	}
	if uint64(len(data)) > graph.recordLimit() {
		return fmt.Errorf("%w: page node exceeds limit", ErrLoadResourceLimit)
	}
	old, err := graph.GetNode(node.ID)
	if err != nil {
		return err
	}
	labelsChanged := old == nil || !slices.Equal(old.Labels, node.Labels)
	if labelsChanged && old != nil {
		for _, label := range old.Labels {
			if err := graph.Tx.Delete(pageLabels, pageStringID(label, node.ID)); err != nil {
				return err
			}
		}
	}
	if err := graph.UpdateNodePropertyIndexes(old, node); err != nil {
		return err
	}
	if old == nil {
		if err := graph.changeCount(pageNodes, true); err != nil {
			return err
		}
	}
	if err := graph.Tx.PutUint64(pageNodes, node.ID, data); err != nil {
		return err
	}
	if labelsChanged {
		for _, label := range node.Labels {
			if err := graph.Tx.Put(pageLabels, pageStringID(label, node.ID), []byte{}); err != nil {
				return err
			}
		}
	}
	return nil
}
func (graph *PageGraph) PutEdge(edge *EdgeRecord) error {
	data, err := encodePageEdgeBounded(edge, graph.recordLimit())
	if err != nil {
		return err
	}
	if uint64(len(data)) > graph.recordLimit() {
		return fmt.Errorf("%w: page edge exceeds limit", ErrLoadResourceLimit)
	}
	for _, id := range []uint64{edge.SourceID, edge.TargetID} {
		exists, err := graph.Tx.Has(pageNodes, pageID(id))
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("page edge endpoint is missing")
		}
	}
	old, err := graph.GetEdge(edge.ID)
	if err != nil {
		return err
	}
	if old != nil {
		if old.SourceID != edge.SourceID {
			if err := graph.Tx.DeleteUint64Pair(pageOutgoing, old.SourceID, edge.ID); err != nil {
				return err
			}
		}
		if old.TargetID != edge.TargetID {
			if err := graph.Tx.DeleteUint64Pair(pageIncoming, old.TargetID, edge.ID); err != nil {
				return err
			}
		}
		if old.Type != edge.Type {
			if err := graph.Tx.Delete(pageEdgeTypes, pageStringID(old.Type, edge.ID)); err != nil {
				return err
			}
		}
	}
	if err := graph.UpdateEdgePropertyIndexes(old, edge); err != nil {
		return err
	}
	if old == nil {
		if err := graph.changeCount(pageEdges, true); err != nil {
			return err
		}
	}
	if err := graph.Tx.PutUint64(pageEdges, edge.ID, data); err != nil {
		return err
	}
	if old == nil || old.SourceID != edge.SourceID || old.TargetID != edge.TargetID || old.Type != edge.Type {
		var outTag [pagePostingCoveringBytes]byte
		pagePostingCoveringValue(edge.Type, edge.TargetID, &outTag)
		if err := graph.Tx.PutUint64Pair(pageOutgoing, edge.SourceID, edge.ID, outTag[:]); err != nil {
			return err
		}
	}
	if old == nil || old.TargetID != edge.TargetID || old.SourceID != edge.SourceID || old.Type != edge.Type {
		var inTag [pagePostingCoveringBytes]byte
		pagePostingCoveringValue(edge.Type, edge.SourceID, &inTag)
		if err := graph.Tx.PutUint64Pair(pageIncoming, edge.TargetID, edge.ID, inTag[:]); err != nil {
			return err
		}
	}
	if old == nil || old.Type != edge.Type {
		if err := graph.Tx.Put(pageEdgeTypes, pageStringID(edge.Type, edge.ID), []byte{}); err != nil {
			return err
		}
	}
	return nil
}
func (graph *PageGraph) removeEdgePostings(edge *EdgeRecord) error {
	if err := graph.Tx.DeleteUint64Pair(pageOutgoing, edge.SourceID, edge.ID); err != nil {
		return err
	}
	if err := graph.Tx.DeleteUint64Pair(pageIncoming, edge.TargetID, edge.ID); err != nil {
		return err
	}
	if err := graph.Tx.Delete(pageEdgeTypes, pageStringID(edge.Type, edge.ID)); err != nil {
		return err
	}
	return nil
}
func (graph *PageGraph) DeleteEdge(id uint64) error {
	edge, err := graph.GetEdge(id)
	if err != nil || edge == nil {
		return err
	}
	if err := graph.UpdateEdgePropertyIndexes(edge, nil); err != nil {
		return err
	}
	if err := graph.removeEdgePostings(edge); err != nil {
		return err
	}
	if err := graph.changeCount(pageEdges, false); err != nil {
		return err
	}
	return graph.Tx.DeleteUint64(pageEdges, id)
}
func (graph *PageGraph) DeleteNode(ctx context.Context, id uint64) error {
	node, err := graph.GetNode(id)
	if err != nil || node == nil {
		return err
	}
	// Scan a bounded batch before mutation: bbolt cursor advancement across
	// deletion is not used to decide which relationships remain.
	for _, bucket := range []string{pageOutgoing, pageIncoming} {
		for {
			ids := make([]uint64, 0, 128)
			err := graph.visitIDs(ctx, bucket, pageID(id), func(edgeID uint64) error {
				ids = append(ids, edgeID)
				if len(ids) == cap(ids) {
					return io.EOF
				}
				return nil
			})
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				break
			}
			for _, edgeID := range ids {
				edge, err := graph.GetEdge(edgeID)
				if err != nil {
					return err
				}
				if edge == nil {
					return errors.New("page adjacency references missing edge")
				}
				if err := graph.DeleteEdge(edgeID); err != nil {
					return err
				}
			}
		}
	}
	for _, label := range node.Labels {
		if err := graph.Tx.Delete(pageLabels, pageStringID(label, id)); err != nil {
			return err
		}
	}
	if err := graph.UpdateNodePropertyIndexes(node, nil); err != nil {
		return err
	}
	if err := graph.PutFTSContext(ctx, id, nil); err != nil {
		return err
	}
	if err := graph.changeCount(pageNodes, false); err != nil {
		return err
	}
	return graph.Tx.DeleteUint64(pageNodes, id)
}

func (graph *PageGraph) count(bucket string) (uint64, error) {
	data, err := graph.Tx.Get("counts", []byte(bucket))
	if err != nil {
		return 0, err
	}
	if data == nil {
		return 0, nil
	}
	if len(data) != 8 {
		return 0, errors.New("invalid page count")
	}
	return binary.BigEndian.Uint64(data), nil
}
func (graph *PageGraph) changeCount(bucket string, add bool) error {
	count, err := graph.count(bucket)
	if err != nil {
		return err
	}
	if add {
		if count == ^uint64(0) {
			return errors.New("page count overflow")
		}
		count++
	} else {
		if count == 0 {
			return errors.New("page count underflow")
		}
		count--
	}
	return graph.Tx.Put("counts", []byte(bucket), pageID(count))
}

// VisitCanonicalEdges visits edges in deterministic edge-type index key order.
// The length prefix groups types by encoded length before their bytes, so this
// is not the exporter's source/target/type order.
func (graph *PageGraph) VisitCanonicalEdges(ctx context.Context, visit func(*EdgeRecord) error) error {
	var visited uint64
	if err := graph.Tx.Scan(ctx, pageEdgeTypes, nil, nil, func(key, _ []byte) error {
		if len(key) < 13 {
			return errors.New("invalid edge type index key")
		}
		typeBytes := binary.BigEndian.Uint32(key)
		if uint64(typeBytes) != uint64(len(key)-12) {
			return errors.New("invalid edge type index key")
		}
		id := binary.BigEndian.Uint64(key[4+typeBytes:])
		edge, err := graph.GetEdge(id)
		if err != nil {
			return err
		}
		if edge == nil || edge.Type != string(key[4:4+typeBytes]) {
			return errors.New("edge type index disagrees with record")
		}
		visited++
		return visit(edge)
	}); err != nil {
		return err
	}
	count, err := graph.count(pageEdges)
	if err != nil {
		return err
	}
	if visited != count {
		return fmt.Errorf("edge type index has %d entries for %d edges", visited, count)
	}
	return nil
}
