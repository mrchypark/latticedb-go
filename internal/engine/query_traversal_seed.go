package engine

import "slices"

// Keep dynamic patterns, predicate trees and inherited bindings on the original
// path, preserving their evaluation order and error short-circuiting.
func (plan *queryPlan) directedTraversalAnchor(tx *Tx, params map[string]any, budget *queryBudget) (uint64, bool, error) {
	if len(plan.matchPatterns) == 0 || !tx.readOnly || plan.mutates() || plan.unwindClause != nil || plan.next != nil || plan.withClause != nil || plan.hasOptionalMatch() || len(plan.matchWhereScopes) > 1 || len(plan.whereClauses) != 1 || plan.wherePredicate != nil || len(plan.inherited) != 0 || len(plan.inheritedSlots) != 0 {
		return 0, false, nil
	}
	first, ok := plan.matchPatterns[0].(edgePattern)
	if !ok || first.Left.Var == "" {
		return 0, false, nil
	}
	clause := plan.whereClauses[0]
	if clause.Kind != whereBindingID || clause.Var != first.Left.Var {
		return 0, false, nil
	}
	previous := ""
	for _, item := range plan.matchPatterns {
		if err := budget.check(0, 0); err != nil {
			return 0, false, err
		}
		edge, ok := item.(edgePattern)
		if !ok || edge.Undirected || edge.VariableLength || len(edge.Properties) != 0 || len(edge.Left.Properties) != 0 || len(edge.Right.Properties) != 0 || len(edge.Left.Labels) != 0 || len(edge.Right.Labels) != 0 || (previous != "" && edge.Left.Var != previous) {
			return 0, false, nil
		}
		previous = edge.Right.Var
	}
	id, found, err := plan.bindingNodeID(first.Left.Var, params)
	if err != nil || !found {
		return 0, false, nil
	}
	return id, true, nil
}

// Filter the first directed edge source, retaining global edge-ID order.
func (plan *queryPlan) directedTraversalIDs(tx *Tx, row queryRow, pattern edgePattern, params map[string]any, budget *queryBudget) ([]uint64, bool, error) {
	id, found, err := plan.directedTraversalAnchor(tx, params, budget)
	if err != nil || !found {
		return nil, false, err
	}
	for _, binding := range row.slots {
		if binding.Bound {
			return nil, false, nil
		}
	}
	first := plan.matchPatterns[0].(edgePattern)
	if first.Left.Var != pattern.Left.Var || first.Right.Var != pattern.Right.Var || first.EdgeVar != pattern.EdgeVar || first.EdgeType != pattern.EdgeType {
		return nil, false, nil
	}
	var ids []uint64
	var charged uint64
	defer func() { budget.releaseTemporary(charged) }()
	// Posting scans check context but do not charge the query work budget.
	visit := func(edgeID uint64) error {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		if len(ids) == cap(ids) {
			capacity := max(8, cap(ids)*2)
			extra := uint64(capacity-cap(ids)) * 8
			if err := budget.chargeTemporary(extra); err != nil {
				return err
			}
			charged += extra
			next := make([]uint64, len(ids), capacity)
			copy(next, ids)
			ids = next
		}
		ids = append(ids, edgeID)
		return nil
	}
	if pattern.EdgeType == "" {
		err = tx.graph.VisitOutgoing(queryScanContext(budget), id, visit)
	} else {
		err = tx.graph.VisitOutgoingTypeHash(queryTypedScanContext(budget), id, pattern.EdgeType, pattern.typedPostingHash(), visit)
	}
	if err != nil {
		return nil, true, err
	}
	if !slices.IsSorted(ids) {
		slices.Sort(ids)
	}
	return ids, true, nil
}
