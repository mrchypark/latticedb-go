package engine

// PageReadTopologyOnly is an internal storage projection hint. The plan guard
// proves that no expression can observe the omitted properties.
func (budget *queryBudget) PageReadTopologyOnly() bool { return budget.topologyOnly }

func (plan *queryPlan) idOnlyTraversalEligible(tx *Tx) bool {
	return tx.readOnly && tx.graph.PageBase != nil && plan.idOnlyTraversal
}

// Compute the immutable projection once, before publishing the cached plan.
func (plan *queryPlan) idOnlyTraversalShape() bool {
	if plan.mutates() || plan.union != nil || plan.next != nil || plan.withClause != nil || plan.unwindClause != nil || len(plan.inherited) != 0 || len(plan.inheritedSlots) != 0 || plan.skipExpr != nil || plan.limitExpr != nil || len(plan.matchWhereScopes) != 1 || plan.wherePredicate != nil || len(plan.whereClauses) > 1 || len(plan.matchPatterns) == 0 {
		return false
	}
	scope := plan.matchWhereScopes[0]
	if scope.optional || scope.predicate != nil || len(scope.pathBindings) != 0 {
		return false
	}
	ret := plan.returnClause
	if ret == nil || ret.Distinct || ret.CountAlias != "" || len(ret.Projections) == 0 {
		return false
	}
	for _, projection := range ret.Projections {
		if projection.Kind != projectionBindingID {
			return false
		}
	}
	for _, order := range plan.orderClauses {
		if order.Kind != projectionBindingID {
			return false
		}
	}
	previous := ""
	seen := make(map[string]bool)
	for i, item := range plan.matchPatterns {
		edge, ok := item.(edgePattern)
		if !ok || edge.Undirected || edge.VariableLength || len(edge.Properties) != 0 || len(edge.PropertyExprs) != 0 || len(edge.Left.Properties) != 0 || len(edge.Left.PropertyExprs) != 0 || len(edge.Right.Properties) != 0 || len(edge.Right.PropertyExprs) != 0 || len(edge.Left.Labels) != 0 || len(edge.Right.Labels) != 0 || edge.Left.Var == "" || edge.Right.Var == "" || i != 0 && edge.Left.Var != previous {
			return false
		}
		if i == 0 {
			if len(plan.whereClauses) == 1 {
				clause := plan.whereClauses[0]
				if clause.Kind != whereBindingID || clause.Var != edge.Left.Var {
					return false
				}
				switch clause.Expr.(type) {
				case literalExpr, paramExpr:
				default:
					return false
				}
			}
			seen[edge.Left.Var] = true
		}
		if seen[edge.Right.Var] || edge.EdgeVar != "" && (seen[edge.EdgeVar] || edge.EdgeVar == edge.Right.Var) {
			return false
		}
		seen[edge.Right.Var] = true
		if edge.EdgeVar != "" {
			seen[edge.EdgeVar] = true
		}
		previous = edge.Right.Var
	}
	return true
}
