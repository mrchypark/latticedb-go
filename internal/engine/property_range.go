package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// PropertyRangeOptions configures ordered property index range or prefix scans.
type PropertyRangeOptions = store.PropertyRangeOptions

func (tx *Tx) FindNodesByLabelPropertyRange(label, property string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.FindNodesByLabelPropertyRangeContext(context.Background(), label, property, opts)
}

func (tx *Tx) FindNodesByLabelPropertyRangeContext(ctx context.Context, label, property string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.findByPropertyRangeContext(ctx, true, store.PropertyIndexDefinition{Scope: label, Property: property}, nil, false, opts)
}

func (tx *Tx) FindNodesByLabelCompositePropertyRange(label, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.FindNodesByLabelCompositePropertyRangeContext(context.Background(), label, partitionProperty, partitionValue, rangeProperty, opts)
}

func (tx *Tx) FindNodesByLabelCompositePropertyRangeContext(ctx context.Context, label, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.findByPropertyRangeContext(ctx, true, store.PropertyIndexDefinition{Scope: label, Property: partitionProperty, SecondaryProperty: rangeProperty}, partitionValue, true, opts)
}

func (tx *Tx) FindEdgesByTypePropertyRange(edgeType, property string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.FindEdgesByTypePropertyRangeContext(context.Background(), edgeType, property, opts)
}

func (tx *Tx) FindEdgesByTypePropertyRangeContext(ctx context.Context, edgeType, property string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.findByPropertyRangeContext(ctx, false, store.PropertyIndexDefinition{Scope: edgeType, Property: property}, nil, false, opts)
}

func (tx *Tx) FindEdgesByTypeCompositePropertyRange(edgeType, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.FindEdgesByTypeCompositePropertyRangeContext(context.Background(), edgeType, partitionProperty, partitionValue, rangeProperty, opts)
}

func (tx *Tx) FindEdgesByTypeCompositePropertyRangeContext(ctx context.Context, edgeType, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]uint64, error) {
	return tx.findByPropertyRangeContext(ctx, false, store.PropertyIndexDefinition{Scope: edgeType, Property: partitionProperty, SecondaryProperty: rangeProperty}, partitionValue, true, opts)
}

func (tx *Tx) findByPropertyRangeContext(ctx context.Context, node bool, definition store.PropertyIndexDefinition, partitionValue any, hasPartition bool, opts PropertyRangeOptions) ([]uint64, error) {
	if tx == nil || tx.closed || tx.db == nil {
		return nil, ErrInactiveTx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if definition.Scope == "" || definition.Property == "" {
		return nil, fmt.Errorf("%w: property index scope and property must be non-empty", ErrInvalidArgument)
	}
	indexes := tx.graph.EdgeProperties
	if node {
		indexes = tx.graph.NodeProperties
	}
	if !indexes.Has(definition) {
		return nil, fmt.Errorf("%w: property index does not exist", ErrUnsupportedOption)
	}
	upserts, _, err := tx.queryIndexUpserts(node, nil)
	if err != nil {
		return nil, err
	}
	var deletes map[uint64]struct{}
	if !tx.readOnly && tx.changes != nil {
		if node {
			deletes = tx.changes.deleteNodes
		} else {
			deletes = tx.changes.deleteEdges
		}
	}
	if len(upserts) == 0 && len(deletes) == 0 {
		var ids []uint64
		_, err := indexes.VisitRangeContext(ctx, definition, partitionValue, hasPartition, opts, nil, func(id uint64) error {
			ids = append(ids, id)
			return nil
		})
		return ids, err
	}
	return tx.findByPropertyRangeWithOverlay(ctx, node, definition, partitionValue, hasPartition, opts, upserts, deletes, nil)
}

func (tx *Tx) findByPropertyRangeWithOverlay(
	ctx context.Context,
	node bool,
	definition store.PropertyIndexDefinition,
	partitionValue any,
	hasPartition bool,
	opts PropertyRangeOptions,
	upserts map[uint64]struct{},
	deletes map[uint64]struct{},
	budget *queryBudget,
) ([]uint64, error) {
	indexes := tx.graph.EdgeProperties
	if node {
		indexes = tx.graph.NodeProperties
	}
	type rankedID struct {
		key string
		id  uint64
	}
	var partPrefix []byte
	if definition.SecondaryProperty != "" {
		enc, ok := store.EncodeSortablePropertyValue(partitionValue)
		if !ok {
			return nil, nil
		}
		partPrefix = enc
	}
	start, end, valid := store.PropertyRangeKeyBounds(partPrefix, opts)
	if !valid {
		return nil, nil
	}
	startStr := string(start)
	endStr := string(end)
	hasEnd := end != nil

	var merged []rankedID
	var charged uint64
	defer func() {
		if budget != nil {
			budget.releaseTemporary(charged)
		}
	}()

	// Collect base index entries excluding uncommitted upserts/deletes.
	baseOpts := opts
	baseOpts.Limit = 0 // apply limit after merging overlay
	var charge func() error
	if budget != nil {
		charge = queryScanCharge(budget)
	}
	_, err := indexes.VisitRangeContext(ctx, definition, partitionValue, hasPartition, baseOpts, charge, func(id uint64) error {
		if _, dirty := upserts[id]; dirty {
			return nil
		}
		if _, deleted := deletes[id]; deleted {
			return nil
		}
		key, ok, err := tx.encodedIndexKeyForEntity(node, id, definition)
		if err != nil || !ok {
			return err
		}
		if budget != nil {
			sz := uint64(len(key) + 24)
			if err := budget.chargeTemporary(sz); err != nil {
				return err
			}
			charged = saturatingAdd(charged, sz)
		}
		merged = append(merged, rankedID{key: key, id: id})
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Collect matching uncommitted upserts.
	for id := range upserts {
		if _, deleted := deletes[id]; deleted {
			continue
		}
		key, ok, err := tx.encodedIndexKeyForEntity(node, id, definition)
		if err != nil {
			return nil, err
		}
		if !ok || key < startStr || (hasEnd && key >= endStr) {
			continue
		}
		if budget != nil {
			sz := uint64(len(key) + 24)
			if err := budget.chargeTemporary(sz); err != nil {
				return nil, err
			}
			charged = saturatingAdd(charged, sz)
		}
		merged = append(merged, rankedID{key: key, id: id})
	}

	slices.SortFunc(merged, func(a, b rankedID) int {
		if a.key != b.key {
			if opts.Descending {
				if a.key > b.key {
					return -1
				}
				return 1
			}
			if a.key < b.key {
				return -1
			}
			return 1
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
	if opts.Limit > 0 && uint(len(merged)) > opts.Limit {
		merged = merged[:opts.Limit]
	}
	ids := make([]uint64, len(merged))
	for i, item := range merged {
		ids[i] = item.id
	}
	return ids, nil
}

func (tx *Tx) encodedIndexKeyForEntity(node bool, id uint64, definition store.PropertyIndexDefinition) (string, bool, error) {
	var scopes []string
	var props store.Properties
	if node {
		rec, err := tx.graph.ReadNode(id)
		if err != nil || rec == nil {
			return "", false, err
		}
		scopes, props = rec.Labels, rec.Properties
	} else {
		rec, err := tx.graph.ReadEdge(id)
		if err != nil || rec == nil {
			return "", false, err
		}
		scopes, props = []string{rec.Type}, rec.Properties
	}
	if !slices.Contains(scopes, definition.Scope) {
		return "", false, nil
	}
	val1, ok1 := props.Lookup(definition.Property)
	if !ok1 {
		return "", false, nil
	}
	enc1, ok := store.EncodeSortablePropertyValue(val1)
	if !ok {
		return "", false, nil
	}
	if definition.SecondaryProperty == "" {
		return string(enc1), true, nil
	}
	val2, ok2 := props.Lookup(definition.SecondaryProperty)
	if !ok2 {
		return "", false, nil
	}
	enc2, ok := store.EncodeSortablePropertyValue(val2)
	if !ok {
		return "", false, nil
	}
	combined := make([]byte, len(enc1)+len(enc2))
	copy(combined, enc1)
	copy(combined[len(enc1):], enc2)
	return string(combined), true, nil
}

// collectRangeBounds extracts combined range/prefix options for a given
// (varName, property) across top-level WHERE clauses.
func (plan *queryPlan) collectRangeBounds(varName, property string, params map[string]any) (store.PropertyRangeOptions, bool, error) {
	var opts store.PropertyRangeOptions
	found := false
	for _, clause := range plan.whereClauses {
		if clause.Var != varName || clause.Property != property {
			continue
		}
		switch clause.Kind {
		case whereLess, whereLessEqual, whereGreater, whereGreaterEqual, whereStartsWith:
		default:
			continue
		}
		switch clause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		val, err := clause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return opts, false, err
		}
		if val == nil {
			continue
		}
		switch clause.Kind {
		case whereStartsWith:
			s, ok := val.(string)
			if !ok {
				continue
			}
			opts.Prefix = s
			opts.HasPrefix = true
			found = true
		case whereGreater, whereGreaterEqual:
			if _, ok := store.EncodeSortablePropertyValue(val); !ok {
				continue
			}
			opts.Min = val
			opts.HasMin = true
			opts.MinInclusive = clause.Kind == whereGreaterEqual
			found = true
		case whereLess, whereLessEqual:
			if _, ok := store.EncodeSortablePropertyValue(val); !ok {
				continue
			}
			opts.Max = val
			opts.HasMax = true
			opts.MaxInclusive = clause.Kind == whereLessEqual
			found = true
		}
	}
	return opts, found, nil
}

func (plan *queryPlan) rangeOrderDescending(varName, property string) bool {
	if len(plan.orderClauses) == 0 {
		return false
	}
	first := plan.orderClauses[0]
	return first.Kind == projectionProperty && first.Var == varName && first.Property == property && first.Desc
}

// indexedNodeCompositeRangeIDs resolves composite (partition_prop = $p AND range_prop <op> $r)
// index scans.
func (plan *queryPlan) indexedNodeCompositeRangeIDs(tx *Tx, pattern nodePattern, params map[string]any, limit uint, budget *queryBudget) ([]uint64, bool, error) {
	for _, eqClause := range plan.whereClauses {
		if eqClause.Kind != whereEquals || eqClause.Var != pattern.Var {
			continue
		}
		switch eqClause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		partVal, err := eqClause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return nil, false, err
		}
		if _, ok := store.EncodeSortablePropertyValue(partVal); !ok {
			continue
		}
		for _, label := range pattern.Labels {
			for def := range tx.graph.NodeProperties.Definitions() {
				if def.Scope != label || def.Property != eqClause.Property || def.SecondaryProperty == "" {
					continue
				}
				opts, ok, err := plan.collectRangeBounds(pattern.Var, def.SecondaryProperty, params)
				if err != nil {
					return nil, false, err
				}
				if !ok {
					continue
				}
				opts.Descending = plan.rangeOrderDescending(pattern.Var, def.SecondaryProperty)
				upserts, overlayBytes, err := tx.queryIndexUpserts(true, budget)
				if err != nil {
					return nil, false, err
				}
				defer budget.releaseTemporary(overlayBytes)
				var deletes map[uint64]struct{}
				if !tx.readOnly && tx.changes != nil {
					deletes = tx.changes.deleteNodes
				}
				var ids []uint64
				if len(upserts) > 0 || len(deletes) > 0 {
					ids, err = tx.findByPropertyRangeWithOverlay(queryScanContext(budget), true, def, partVal, true, opts, upserts, deletes, budget)
					if err != nil {
						return nil, false, err
					}
				} else {
					var charged uint64
					defer func() { budget.releaseTemporary(charged) }()
					_, err = tx.graph.NodeProperties.VisitRangeContext(queryScanContext(budget), def, partVal, true, opts, queryScanCharge(budget), func(id uint64) error {
						if err := budget.chargeTemporary(8); err != nil {
							return err
						}
						charged = saturatingAdd(charged, 8)
						ids = append(ids, id)
						return nil
					})
					if err != nil {
						return nil, false, err
					}
				}
				slices.Sort(ids)
				ids = slices.Compact(ids)
				if limit != ^uint(0) && !store.PropertyRangeHasTruncatedBound(partVal, opts) && len(plan.whereClauses) <= 2 && len(plan.orderClauses) == 0 && len(pattern.Labels) == 1 && len(pattern.Properties) == 0 && len(pattern.PropertyExprs) == 0 && uint(len(ids)) > limit {
					ids = ids[:limit]
				}
				return ids, true, nil
			}
		}
	}
	return nil, false, nil
}

// isConstantInExpr reports whether expr is a row-independent IN list expression
// (literal, parameter, or list literal of literals/parameters) safe to evaluate
// before scanning rows.
func isConstantInExpr(expr valueExpr) bool {
	switch e := expr.(type) {
	case literalExpr, paramExpr:
		return true
	case listLiteralExpr:
		for _, item := range e.Items {
			switch item.(type) {
			case literalExpr, paramExpr:
			default:
				return false
			}
		}
		return true
	default:
		return false
	}
}

// indexedNodeInOrRangeIDs resolves multi-key IN ($list) and single-property
// ordered range / prefix scans when no equality index was selected.
func (plan *queryPlan) indexedNodeInOrRangeIDs(tx *Tx, pattern nodePattern, params map[string]any, limit uint, budget *queryBudget) ([]uint64, bool, error) {
	// 1. Multi-key IN index lookup: WHERE n.prop IN $list
	for _, clause := range plan.whereClauses {
		if clause.Kind != whereIn || clause.Var != pattern.Var || !isConstantInExpr(clause.Expr) {
			continue
		}
		for _, label := range pattern.Labels {
			def := store.PropertyIndexDefinition{Scope: label, Property: clause.Property}
			if !tx.graph.NodeProperties.Has(def) {
				continue
			}
			evalBytesBefore := budget.bytes
			val, err := clause.Expr.eval(queryRow{}, params, budget)
			if budget.bytes > evalBytesBefore {
				budget.releaseTemporary(uint64(budget.bytes - evalBytesBefore))
			}
			if err != nil {
				return nil, false, err
			}
			items, ok := val.([]any)
			if !ok {
				break
			}
			hasNested := false
			for _, item := range items {
				if item != nil && hasNestedNumericValue(item) {
					hasNested = true
					break
				}
			}
			if hasNested {
				break
			}
			upserts, overlayBytes, err := tx.queryIndexUpserts(true, budget)
			if err != nil {
				return nil, false, err
			}
			defer budget.releaseTemporary(overlayBytes)
			var ids []uint64
			var charged uint64
			defer func() { budget.releaseTemporary(charged) }()
			for _, item := range items {
				if item == nil {
					continue
				}
				probe := func(v any) error {
					_, err := tx.graph.NodeProperties.VisitContext(queryScanContext(budget), def, v, queryScanCharge(budget), func(id uint64) error {
						if err := budget.chargeTemporary(8); err != nil {
							return err
						}
						charged = saturatingAdd(charged, 8)
						ids = append(ids, id)
						return nil
					})
					return err
				}
				if err := probe(item); err != nil {
					return nil, false, err
				}
				if alt, ok := alternateNumericIndexValue(item); ok {
					if err := probe(alt); err != nil {
						return nil, false, err
					}
				}
				for id := range upserts {
					node, err := budget.readNode(tx.graph, id)
					if err != nil {
						return nil, false, err
					}
					if nodeMatchesPropertyIndex(node, def, item) {
						if err := budget.chargeTemporary(8); err != nil {
							return nil, false, err
						}
						charged = saturatingAdd(charged, 8)
						ids = append(ids, id)
					}
				}
			}
			slices.Sort(ids)
			ids = slices.Compact(ids)
			if limit != ^uint(0) && len(plan.whereClauses) == 1 && len(plan.orderClauses) == 0 && len(pattern.Labels) == 1 && len(pattern.Properties) == 0 && len(pattern.PropertyExprs) == 0 && uint(len(ids)) > limit {
				ids = ids[:limit]
			}
			return ids, true, nil
		}
	}

	// 2. Ordered range / prefix scan: WHERE n.prop >= $a AND n.prop <= $b, or STARTS WITH
	for _, clause := range plan.whereClauses {
		if clause.Var != pattern.Var {
			continue
		}
		switch clause.Kind {
		case whereLess, whereLessEqual, whereGreater, whereGreaterEqual, whereStartsWith:
		default:
			continue
		}
		for _, label := range pattern.Labels {
			def := store.PropertyIndexDefinition{Scope: label, Property: clause.Property}
			if !tx.graph.NodeProperties.Has(def) {
				continue
			}
			opts, ok, err := plan.collectRangeBounds(pattern.Var, clause.Property, params)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				continue
			}
			opts.Descending = plan.rangeOrderDescending(pattern.Var, clause.Property)
			if limit != ^uint(0) && !store.PropertyRangeHasTruncatedBound(nil, opts) && len(plan.whereClauses) == 1 && len(plan.orderClauses) == 0 && len(pattern.Labels) == 1 && len(pattern.Properties) == 0 && len(pattern.PropertyExprs) == 0 {
				opts.Limit = limit
			}
			upserts, overlayBytes, err := tx.queryIndexUpserts(true, budget)
			if err != nil {
				return nil, false, err
			}
			defer budget.releaseTemporary(overlayBytes)
			var deletes map[uint64]struct{}
			if !tx.readOnly && tx.changes != nil {
				deletes = tx.changes.deleteNodes
			}
			var ids []uint64
			if len(upserts) > 0 || len(deletes) > 0 {
				ids, err = tx.findByPropertyRangeWithOverlay(queryScanContext(budget), true, def, nil, false, opts, upserts, deletes, budget)
				if err != nil {
					return nil, false, err
				}
			} else {
				var charged uint64
				defer func() { budget.releaseTemporary(charged) }()
				_, err = tx.graph.NodeProperties.VisitRangeContext(queryScanContext(budget), def, nil, false, opts, queryScanCharge(budget), func(id uint64) error {
					if err := budget.chargeTemporary(8); err != nil {
						return err
					}
					charged = saturatingAdd(charged, 8)
					ids = append(ids, id)
					return nil
				})
				if err != nil {
					return nil, false, err
				}
			}
			slices.Sort(ids)
			ids = slices.Compact(ids)
			return ids, true, nil
		}
	}

	return nil, false, nil
}

func explainNodeRangeOrInIndexAccess(plan *queryPlan, tx *Tx, node nodePattern, params map[string]any) (string, bool) {
	// Composite (partition, range) index
	for _, eqClause := range plan.whereClauses {
		if eqClause.Kind != whereEquals || eqClause.Var != node.Var {
			continue
		}
		for _, label := range node.Labels {
			for def := range tx.graph.NodeProperties.Definitions() {
				if def.Scope != label || def.Property != eqClause.Property || def.SecondaryProperty == "" {
					continue
				}
				if _, ok, err := plan.collectRangeBounds(node.Var, def.SecondaryProperty, params); err == nil && ok {
					return "node_property_composite:" + label + ".(" + def.Property + "," + def.SecondaryProperty + ")", true
				}
			}
		}
	}
	// Multi-key IN index
	for _, clause := range plan.whereClauses {
		if clause.Kind != whereIn || clause.Var != node.Var || !isConstantInExpr(clause.Expr) {
			continue
		}
		for _, label := range node.Labels {
			if tx.graph.NodeProperties.Has(propertyIndexDefinition(label, clause.Property)) {
				return "node_property_in:" + label + "." + clause.Property, true
			}
		}
	}
	// Ordered range / prefix index
	for _, clause := range plan.whereClauses {
		if clause.Var != node.Var {
			continue
		}
		switch clause.Kind {
		case whereLess, whereLessEqual, whereGreater, whereGreaterEqual, whereStartsWith:
		default:
			continue
		}
		for _, label := range node.Labels {
			if tx.graph.NodeProperties.Has(propertyIndexDefinition(label, clause.Property)) {
				if _, ok, err := plan.collectRangeBounds(node.Var, clause.Property, params); err == nil && ok {
					return "node_property_range:" + label + "." + clause.Property, true
				}
			}
		}
	}
	return "", false
}
