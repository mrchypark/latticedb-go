package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// ShortestPathOptions configures bidirectional BFS shortest path search.
type ShortestPathOptions struct {
	EdgeTypes []string
	Direction SearchGraphDirection
	MaxHops   uint8
	AllPaths  bool
	MaxWork   uint64
	MaxBytes  uint64
}

// ShortestPath describes one shortest path between two nodes.
type ShortestPath struct {
	NodeIDs []uint64
	EdgeIDs []uint64
	Hops    uint8
}

func (db *DB) ShortestPathContext(ctx context.Context, fromID, toID uint64, opts ShortestPathOptions) ([]ShortestPath, error) {
	var paths []ShortestPath
	err := db.View(func(tx *Tx) error {
		var err error
		paths, err = tx.ShortestPathContext(ctx, fromID, toID, opts)
		return err
	})
	return paths, err
}

// ShortestPathContext finds the shortest path(s) between fromID and toID using
// bidirectional frontier-balanced BFS (O(d^(k/2))).
func (tx *Tx) ShortestPathContext(ctx context.Context, fromID, toID uint64, opts ShortestPathOptions) ([]ShortestPath, error) {
	if tx == nil || tx.closed {
		return nil, ErrInactiveTx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, et := range opts.EdgeTypes {
		if err := store.ValidateEdgeType(et); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
	}
	maxHops := opts.MaxHops
	if maxHops == 0 {
		maxHops = 6
	}
	if maxHops > 16 {
		return nil, fmt.Errorf("%w: MaxHops %d exceeds limit 16", ErrInvalidArgument, maxHops)
	}
	budget, err := newDirectSearchBudget(ctx, opts.MaxWork, opts.MaxBytes, 64)
	if err != nil {
		return nil, err
	}
	ctx = store.WithPageReadBudget(budget.ctx, budget)

	// Verify endpoints exist.
	fromNode, err := tx.graph.ReadNode(fromID)
	if err != nil {
		return nil, pageStorageOpenError(err)
	}
	if fromNode == nil {
		return nil, nil
	}
	if fromID == toID {
		return []ShortestPath{{NodeIDs: []uint64{fromID}, Hops: 0}}, nil
	}
	toNode, err := tx.graph.ReadNode(toID)
	if err != nil {
		return nil, pageStorageOpenError(err)
	}
	if toNode == nil {
		return nil, nil
	}

	type parentLink struct {
		prevNode uint64
		edgeID   uint64
	}
	// Bidirectional BFS state.
	fwdDist := map[uint64]uint8{fromID: 0}
	bwdDist := map[uint64]uint8{toID: 0}
	fwdParents := map[uint64][]parentLink{}
	bwdParents := map[uint64][]parentLink{}
	fwdFrontier := []uint64{fromID}
	bwdFrontier := []uint64{toID}

	var fwdDepth, bwdDepth uint8
	var meetings []uint64
	meetingSeen := map[uint64]struct{}{}

	reverseDir := func(d SearchGraphDirection) SearchGraphDirection {
		switch d {
		case SearchGraphOutgoing:
			return SearchGraphIncoming
		case SearchGraphIncoming:
			return SearchGraphOutgoing
		default:
			return SearchGraphBoth
		}
	}

	for len(fwdFrontier) > 0 && len(bwdFrontier) > 0 && fwdDepth+bwdDepth < maxHops {
		expandForward := len(fwdFrontier) <= len(bwdFrontier)
		var frontier []uint64
		var dir SearchGraphDirection
		var ownDist, otherDist map[uint64]uint8
		var ownParents map[uint64][]parentLink
		var nextDepth uint8

		if expandForward {
			frontier = fwdFrontier
			dir = opts.Direction
			ownDist, otherDist = fwdDist, bwdDist
			ownParents = fwdParents
			fwdDepth++
			nextDepth = fwdDepth
		} else {
			frontier = bwdFrontier
			dir = reverseDir(opts.Direction)
			ownDist, otherDist = bwdDist, fwdDist
			ownParents = bwdParents
			bwdDepth++
			nextDepth = bwdDepth
		}

		nextFrontier := make([]uint64, 0)
		for _, cur := range frontier {
			if err := visitSearchGraphAdjacency(ctx, tx.graph, cur, dir, opts.EdgeTypes, func(edgeID, neighborID uint64, edgeType string) error {
				if len(opts.EdgeTypes) > 0 && !slices.Contains(opts.EdgeTypes, edgeType) {
					return nil
				}
				if err := budget.add(1); err != nil {
					return err
				}
				if existingDepth, seen := ownDist[neighborID]; seen {
					if opts.AllPaths && existingDepth == nextDepth {
						ownParents[neighborID] = append(ownParents[neighborID], parentLink{prevNode: cur, edgeID: edgeID})
					}
					return nil
				}
				ownDist[neighborID] = nextDepth
				ownParents[neighborID] = []parentLink{{prevNode: cur, edgeID: edgeID}}
				nextFrontier = append(nextFrontier, neighborID)
				if _, hit := otherDist[neighborID]; hit {
					if _, dup := meetingSeen[neighborID]; !dup {
						meetingSeen[neighborID] = struct{}{}
						meetings = append(meetings, neighborID)
					}
				}
				return nil
			}); err != nil {
				return nil, pageStorageOpenError(err)
			}
		}

		if expandForward {
			fwdFrontier = nextFrontier
		} else {
			bwdFrontier = nextFrontier
		}

		if len(meetings) > 0 {
			break
		}
	}

	if len(meetings) == 0 {
		return nil, nil
	}
	slices.Sort(meetings)

	var reconstructFwd func(id uint64) ([][]uint64, [][]uint64, error)
	reconstructFwd = func(id uint64) ([][]uint64, [][]uint64, error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := budget.add(1); err != nil {
			return nil, nil, err
		}
		if id == fromID {
			return [][]uint64{{fromID}}, [][]uint64{{}}, nil
		}
		var allN, allE [][]uint64
		for _, p := range fwdParents[id] {
			subN, subE, err := reconstructFwd(p.prevNode)
			if err != nil {
				return nil, nil, err
			}
			for i := range subN {
				if err := budget.add(uint64(len(subN[i]) + 1)); err != nil {
					return nil, nil, err
				}
				if err := budget.reserveBytes(uint64(len(subN[i])+len(subE[i])+2) * 8); err != nil {
					return nil, nil, err
				}
				n := append(slices.Clone(subN[i]), id)
				e := append(slices.Clone(subE[i]), p.edgeID)
				allN = append(allN, n)
				allE = append(allE, e)
				if !opts.AllPaths {
					return allN, allE, nil
				}
			}
		}
		return allN, allE, nil
	}

	var reconstructBwd func(id uint64) ([][]uint64, [][]uint64, error)
	reconstructBwd = func(id uint64) ([][]uint64, [][]uint64, error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := budget.add(1); err != nil {
			return nil, nil, err
		}
		if id == toID {
			return [][]uint64{{}}, [][]uint64{{}}, nil
		}
		var allN, allE [][]uint64
		for _, p := range bwdParents[id] {
			subN, subE, err := reconstructBwd(p.prevNode)
			if err != nil {
				return nil, nil, err
			}
			for i := range subN {
				if err := budget.add(uint64(len(subN[i]) + 1)); err != nil {
					return nil, nil, err
				}
				if err := budget.reserveBytes(uint64(len(subN[i])+len(subE[i])+2) * 8); err != nil {
					return nil, nil, err
				}
				n := append([]uint64{p.prevNode}, subN[i]...)
				e := append([]uint64{p.edgeID}, subE[i]...)
				allN = append(allN, n)
				allE = append(allE, e)
				if !opts.AllPaths {
					return allN, allE, nil
				}
			}
		}
		return allN, allE, nil
	}

	var results []ShortestPath
	for _, mid := range meetings {
		fn, fe, err := reconstructFwd(mid)
		if err != nil {
			return nil, err
		}
		bn, be, err := reconstructBwd(mid)
		if err != nil {
			return nil, err
		}
		for i := range fn {
			for j := range bn {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if err := budget.add(uint64(len(fn[i]) + len(bn[j]))); err != nil {
					return nil, err
				}
				if err := budget.reserveBytes(uint64(len(fn[i])+len(bn[j])+len(fe[i])+len(be[j])) * 8); err != nil {
					return nil, err
				}
				nodes := append(slices.Clone(fn[i]), bn[j]...)
				edges := append(slices.Clone(fe[i]), be[j]...)
				results = append(results, ShortestPath{
					NodeIDs: nodes,
					EdgeIDs: edges,
					Hops:    uint8(len(edges)),
				})
				if !opts.AllPaths {
					return results, nil
				}
			}
		}
	}
	return results, nil
}
