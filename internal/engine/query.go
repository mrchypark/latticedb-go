package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/mrchypark/latticedb-go/internal/search"
	"github.com/mrchypark/latticedb-go/internal/store"
)

type queryPlan struct {
	idOnlyTraversal  bool
	slots            map[string]int
	unwindClause     *unwindClause
	matchPatterns    []matchPattern
	matchWhereScopes []matchWhereScope
	whereClauses     []*whereClause
	wherePredicate   wherePredicate
	createNode       *createNodeClause
	createPatterns   []createPatternClause
	setClauses       []*setClause
	createClause     *createClause
	mergeClause      *mergeClause
	removeClause     *removeClause
	deleteClause     *deleteClause
	returnClause     *returnClause
	orderClauses     []orderClause
	skipExpr         valueExpr
	limitExpr        valueExpr
	withClause       *returnClause
	withWhere        wherePredicate
	withOrder        []orderClause
	withSkipExpr     valueExpr
	withLimitExpr    valueExpr
	next             *queryPlan
	union            *queryUnionPlan
	inherited        []string
	inheritedSlots   []string
	inheritedRoles   map[string]bindingRole
}

type matchPattern interface {
	apply(tx *Tx, rows []queryRow, budget *queryBudget) ([]queryRow, error)
}

type matchWhereScope struct {
	patterns     []matchPattern
	pathBindings []pathBinding
	clauses      []*whereClause
	predicate    wherePredicate
	optional     bool
}

// queryBudget tracks cumulative work and logical live bytes. Live bytes include
// returned results, materialized query rows, and scoped scratch; it is not an
// estimate of process RSS.
type queryBudget struct {
	ctx          context.Context
	activeTx     *Tx
	params       map[string]any
	existsStages *existsEvalState
	matchRowSink func(queryRow) error
	maxRows      uint32
	maxWork      uint32
	maxBytes     uint32
	work         uint32
	bytes        uint32
	// Source storage has a separate ledger: expression scratch checkpoints
	// must never release a disk record retained by a row or path.
	sourceContext     context.Context
	residentSources   bool
	topologyOnly      bool
	sourceBytes       uint64
	mutationBytes     uint64
	source            *querySources
	recycledSources   *querySources
	vectorNamespace   *store.VectorNamespace
	approximateVector bool
	vectorEfSearch    uint16
}

const queryRowBytes = 128

var queryBudgetPool = sync.Pool{New: func() any { return new(queryBudget) }}

func newQueryBudget(ctx context.Context, opts QueryOptions) *queryBudget {
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.MaxRows == 0 {
		opts.MaxRows = 1_000_000
	}
	if opts.MaxWork == 0 {
		opts.MaxWork = 10_000_000
	}
	if opts.MaxBytes == 0 {
		opts.MaxBytes = 64 << 20
	}
	budget := queryBudgetPool.Get().(*queryBudget)
	var namespace *store.VectorNamespace
	if opts.VectorNamespace != nil {
		copy := *opts.VectorNamespace
		namespace = &copy
	}
	*budget = queryBudget{
		ctx:               ctx,
		maxRows:           uint32(min(opts.MaxRows, uint64(^uint32(0)))),
		maxWork:           uint32(min(opts.MaxWork, uint64(^uint32(0)))),
		maxBytes:          uint32(min(opts.MaxBytes, uint64(^uint32(0)))),
		vectorNamespace:   namespace,
		approximateVector: opts.ApproximateVector,
		vectorEfSearch:    opts.VectorEfSearch,
	}
	return budget
}

func releaseQueryBudget(budget *queryBudget) {
	budget.closeSources()
	*budget = queryBudget{}
	queryBudgetPool.Put(budget)
}

func (budget *queryBudget) check(work uint64, rows int) error {
	if budget.ctx != nil {
		if err := budget.ctx.Err(); err != nil {
			return err
		}
	}
	if work > uint64(budget.maxWork-budget.work) {
		return fmt.Errorf("%w: query work exceeds %d", ErrResourceLimit, budget.maxWork)
	}
	budget.work += uint32(work)
	if uint64(rows) > uint64(budget.maxRows) {
		return fmt.Errorf("%w: query rows exceed %d", ErrResourceLimit, budget.maxRows)
	}
	if uint64(rows) > budget.RemainingPageReadBytes()/queryRowBytes {
		return fmt.Errorf("%w: query temporary bytes exceed %d", ErrResourceLimit, budget.maxBytes)
	}
	return nil
}

func (budget *queryBudget) checkRows(rows int) error {
	if budget.ctx != nil {
		if err := budget.ctx.Err(); err != nil {
			return err
		}
	}
	if uint64(rows) > uint64(budget.maxRows) {
		return fmt.Errorf("%w: query rows exceed %d", ErrResourceLimit, budget.maxRows)
	}
	return nil
}

func (budget *queryBudget) chargeRows(rows int) error {
	return budget.chargeTemporary(uint64(rows) * queryRowBytes)
}

func (budget *queryBudget) releaseRows(rows int) {
	budget.releaseTemporary(uint64(rows) * queryRowBytes)
}

// transferRows reserves the new materialized rows while the input rows remain
// live, then transfers their logical ownership to the output buffer.
func (budget *queryBudget) transferRows(input, output int) error {
	if err := budget.check(0, output); err != nil {
		return err
	}
	budget.releaseRows(input)
	return budget.chargeRows(output)
}

func (budget *queryBudget) chargeResult(bytes uint64) error {
	return budget.chargeBytes(bytes, "result")
}

func (budget *queryBudget) chargeTemporary(bytes uint64) error {
	return budget.chargeBytes(bytes, "temporary")
}

func (budget *queryBudget) releaseTemporary(bytes uint64) {
	budget.bytes -= uint32(min(bytes, uint64(budget.bytes)))
}

func (budget *queryBudget) chargeBytes(bytes uint64, kind string) error {
	if bytes > budget.RemainingPageReadBytes() {
		return fmt.Errorf("%w: query %s bytes exceed %d", ErrResourceLimit, kind, budget.maxBytes)
	}
	budget.bytes += uint32(bytes)
	return nil
}

type nodePattern struct {
	Var           string
	Labels        []string
	Properties    map[string]any
	PropertyExprs map[string]valueExpr
}

type edgePattern struct {
	Left           nodePattern
	EdgeVar        string
	EdgeType       string
	edgeTypeHash   uint32
	edgeTypeHashed bool
	Properties     map[string]any
	PropertyExprs  map[string]valueExpr
	Right          nodePattern
	Undirected     bool
	VariableLength bool
	MinHops        int
	MaxHops        int // -1 uses the number of live edges as the relationship-simple bound.
}

func (pattern edgePattern) typedPostingHash() uint32 {
	if pattern.edgeTypeHashed {
		return pattern.edgeTypeHash
	}
	return store.PagePostingTypeHash(pattern.EdgeType)
}

type whereClause struct {
	Kind     whereKind
	Var      string
	Property string
	Expr     valueExpr
	LeftExpr valueExpr
	Operator whereKind
}

type whereKind string

const (
	whereEquals       whereKind = "equals"
	whereNotEquals    whereKind = "not_equals"
	whereLess         whereKind = "less"
	whereLessEqual    whereKind = "less_equal"
	whereGreater      whereKind = "greater"
	whereGreaterEqual whereKind = "greater_equal"
	whereIn           whereKind = "in"
	whereStartsWith   whereKind = "starts_with"
	whereEndsWith     whereKind = "ends_with"
	whereContains     whereKind = "contains"
	whereRegex        whereKind = "regex"
	whereIsNull       whereKind = "is_null"
	whereIsNotNull    whereKind = "is_not_null"
	whereVector       whereKind = "vector"
	whereFTS          whereKind = "fts"
	whereBindingID    whereKind = "binding_id"
	whereExpression   whereKind = "expression"
)

type wherePredicate interface {
	eval(queryRow, map[string]any, *queryBudget) (predicateTruth, error)
}

type predicateTruth int8

const (
	predicateUnknown predicateTruth = iota
	predicateFalse
	predicateTrue
)

type booleanPredicate struct {
	Operator string
	Items    []wherePredicate
}

type notPredicate struct {
	Item wherePredicate
}

type setClause struct {
	Kind     setKind
	Var      string
	Property string
	Label    string
	Expr     valueExpr
}

type createClause struct {
	SourceVar string
	TargetVar string
	EdgeVar   string
	EdgeType  string
	Props     map[string]valueExpr
	Patterns  []createPatternClause
}

type createNodeClause struct {
	Var    string
	Labels []string
	Props  map[string]valueExpr
}

type createPatternClause struct {
	Nodes []nodePattern
	Edges []edgePattern
}

type setKind string

const (
	setProperty setKind = "property"
	setReplace  setKind = "replace"
	setMerge    setKind = "merge"
	setLabel    setKind = "label"
)

type removeClause struct {
	Items []removeItem
}

type removeItem struct {
	Var      string
	Property string
	Label    string
}

type deleteClause struct {
	Vars   []string
	Detach bool
}

type unwindClause struct {
	Expr valueExpr
	Var  string
}

type returnClause struct {
	CountVar      string
	CountAlias    string
	CountExported bool
	Projections   []projection
	Distinct      bool
}

type projection struct {
	Kind      projectionKind
	Var       string
	Property  string
	Alias     string
	Raw       string
	Expr      valueExpr
	Aggregate aggregateKind
	CountAll  bool
	Distinct  bool
	// ExplicitAlias records whether the item carried an AS alias, which decides
	// whether its name crosses a WITH boundary.
	ExplicitAlias bool
	// QuotedVar records a backtick-quoted binding item, whose decoded name is a
	// legitimate export even though it is not shaped like an unquoted identifier.
	QuotedVar bool
}

type orderClause struct {
	Kind     projectionKind
	Var      string
	Property string
	Expr     valueExpr
	Raw      string
	Desc     bool
	Alias    string
}

type projectionKind string

const (
	projectionProperty  projectionKind = "property"
	projectionBindingID projectionKind = "binding_id"
	projectionValue     projectionKind = "value"
	projectionExpr      projectionKind = "expr"
	projectionAggregate projectionKind = "aggregate"
)

type queryRow struct {
	slots []boundValue
	index map[string]int
	Order float64
}

type queryIterator interface {
	Next() (queryRow, bool, error)
	Close()
}

type sliceQueryIterator struct {
	handoff queryRow
	rows    []queryRow
	budget  *queryBudget
}

func (it *sliceQueryIterator) Next() (queryRow, bool, error) {
	it.handoff = queryRow{}
	if err := it.budget.maybeSweepSources(); err != nil {
		return queryRow{}, false, err
	}
	if len(it.rows) == 0 {
		return queryRow{}, false, nil
	}
	row := it.rows[0]
	it.handoff = row
	it.rows[0] = queryRow{}
	it.rows = it.rows[1:]
	return row, true, nil
}

func (it *sliceQueryIterator) Close() {
	it.handoff = queryRow{}
	if it.budget != nil {
		it.budget.releaseRows(len(it.rows))
	}
	it.rows = nil
}

type filterQueryIterator struct {
	input  queryIterator
	eval   func(queryRow) (bool, error)
	budget *queryBudget
}

func (it *filterQueryIterator) Close() { it.input.Close() }

func (it *filterQueryIterator) Next() (queryRow, bool, error) {
	for {
		row, ok, err := it.input.Next()
		if err != nil || !ok {
			return queryRow{}, ok, err
		}
		keep, err := it.eval(row)
		if err != nil {
			it.budget.releaseRows(1)
			return queryRow{}, false, err
		}
		if keep {
			return row, true, nil
		}
		it.budget.releaseRows(1)
	}
}

type limitQueryIterator struct {
	input  queryIterator
	skip   int
	limit  int
	seen   int
	budget *queryBudget
}

func (it *limitQueryIterator) Close() { it.input.Close() }

type patternQueryIterator struct {
	handoff queryRow
	plan    *queryPlan
	tx      *Tx
	input   queryIterator
	pattern matchPattern
	params  map[string]any
	limit   uint
	budget  *queryBudget
	pending []queryRow
	emitted int
	search  *querySearchCandidate
}

func (it *patternQueryIterator) Close() {
	it.handoff = queryRow{}
	it.budget.releaseRows(len(it.pending))
	it.pending = nil
	if it.search != nil {
		it.budget.releaseTemporary(it.search.bytes)
		it.search = nil
	}
	it.input.Close()
}

type whereQueryIterator struct {
	handoff queryRow
	input   queryIterator
	tx      *Tx
	clause  *whereClause
	params  map[string]any
	budget  *queryBudget
	pending []queryRow
}

func (it *whereQueryIterator) Close() {
	it.handoff = queryRow{}
	it.budget.releaseRows(len(it.pending))
	it.pending = nil
	it.input.Close()
}

func (it *whereQueryIterator) Next() (queryRow, bool, error) {
	it.handoff = queryRow{}
	if err := it.budget.maybeSweepSources(); err != nil {
		return queryRow{}, false, err
	}
	for {
		if len(it.pending) != 0 {
			row := it.pending[0]
			it.handoff = row
			it.pending[0] = queryRow{}
			it.pending = it.pending[1:]
			return row, true, nil
		}
		row, ok, err := it.input.Next()
		if err != nil || !ok {
			return queryRow{}, ok, err
		}
		it.pending, err = it.clause.apply(it.tx, []queryRow{row}, it.params, it.budget)
		if err != nil {
			it.budget.releaseRows(1)
			return queryRow{}, false, err
		}
		if len(it.pending) == 0 {
			it.budget.releaseRows(1)
		}
	}
}

func (it *patternQueryIterator) Next() (queryRow, bool, error) {
	it.handoff = queryRow{}
	if err := it.budget.maybeSweepSources(); err != nil {
		return queryRow{}, false, err
	}
	for {
		if len(it.pending) != 0 {
			row := it.pending[0]
			if err := it.budget.checkRows(it.emitted + 1); err != nil {
				return queryRow{}, false, err
			}
			it.handoff = row
			it.pending[0] = queryRow{}
			it.pending = it.pending[1:]
			it.emitted++
			return row, true, nil
		}
		row, ok, err := it.input.Next()
		if err != nil || !ok {
			return queryRow{}, ok, err
		}
		it.pending, err = it.apply(row)
		if err != nil {
			it.budget.releaseRows(1)
			return queryRow{}, false, err
		}
		if err := it.budget.transferRows(1, len(it.pending)); err != nil {
			it.budget.releaseRows(1)
			return queryRow{}, false, err
		}
	}
}

func (it *patternQueryIterator) apply(row queryRow) ([]queryRow, error) {
	if node, ok := it.pattern.(nodePattern); ok {
		if existing, bound := row.get(node.Var); bound {
			if existing.Node == nil {
				return nil, it.budget.check(1, 0)
			}
			return node.applyID(it.tx, []queryRow{row}, existing.Node.ID, nil, it.budget)
		}
		if nodeID, found, err := it.plan.bindingNodeID(node.Var, it.params); err != nil {
			return nil, err
		} else if found {
			return node.applyID(it.tx, []queryRow{row}, nodeID, nil, it.budget)
		}
		if it.search != nil {
			search := it.search
			it.search = nil
			defer it.budget.releaseTemporary(search.bytes)
			var rows []queryRow
			if len(search.vectorResults) != 0 {
				for _, result := range search.vectorResults {
					var err error
					rows, err = node.applyID(it.tx, []queryRow{row}, result.NodeID, rows, it.budget)
					if err != nil {
						return nil, err
					}
				}
			} else {
				for _, nodeID := range search.nodeIDs {
					var err error
					rows, err = node.applyID(it.tx, []queryRow{row}, nodeID, rows, it.budget)
					if err != nil {
						return nil, err
					}
				}
			}
			return rows, nil
		}
		if nodeIDs, found, err := it.plan.indexedNodeIDs(it.tx, node, it.params, it.limit, it.budget); err != nil {
			return nil, err
		} else if found {
			bytes := uint64(cap(nodeIDs)) * 8
			if err := it.budget.chargeTemporary(bytes); err != nil {
				return nil, err
			}
			defer it.budget.releaseTemporary(bytes)
			var rows []queryRow
			for _, nodeID := range nodeIDs {
				rows, err = node.applyID(it.tx, []queryRow{row}, nodeID, rows, it.budget)
				if err != nil {
					return nil, err
				}
			}
			return rows, nil
		}
	}
	if edge, ok := it.pattern.(edgePattern); ok {
		if edge.VariableLength {
			return edge.applyVariable(it.tx, row, it.params, it.budget)
		}
		if edgeIDs, found, err := it.plan.directedTraversalIDs(it.tx, row, edge, it.params, it.budget); err != nil {
			return nil, err
		} else if found {
			return edge.applyIDs(it.tx, []queryRow{row}, edgeIDs, it.budget)
		}
		if edgeIDs, found, err := it.plan.indexedEdgeIDs(it.tx, edge, it.params, it.budget); err != nil {
			return nil, err
		} else if found {
			return edge.applyIDs(it.tx, []queryRow{row}, edgeIDs, it.budget)
		}
	}
	return it.pattern.apply(it.tx, []queryRow{row}, it.budget)
}

func newPatternQueryIterator(plan *queryPlan, tx *Tx, input queryIterator, pattern matchPattern, params map[string]any, limit, skip int, budget *queryBudget, search *querySearchCandidate) *patternQueryIterator {
	lookupLimit := uint(0)
	if node, ok := pattern.(nodePattern); ok {
		lookupLimit = plan.indexedNodeLookupLimit(node, limit, skip)
	}
	if search != nil {
		lookupLimit = ^uint(0)
	}
	return &patternQueryIterator{plan: plan, tx: tx, input: input, pattern: pattern, params: params, limit: lookupLimit, budget: budget, search: search}
}

func applyWhereQueryStream(stream queryIterator, tx *Tx, params map[string]any, budget *queryBudget, clauses []*whereClause, predicate wherePredicate) (queryIterator, error) {
	streamRoot := budget.iteratorSources(stream)
	defer streamRoot.close(budget)
	for _, clause := range clauses {
		if clause.Kind == whereVector || clause.Kind == whereFTS {
			var rows []queryRow
			if !budget.residentSources {
				defer budget.sourceRows(func() []queryRow { return rows })()
			}
			for {
				row, ok, err := stream.Next()
				if err != nil {
					budget.releaseRows(len(rows))
					stream.Close()
					return nil, err
				}
				if !ok {
					break
				}
				rows = append(rows, row)
			}
			stream.Close()
			inputRows := len(rows)
			var err error
			rows, err = clause.apply(tx, rows, params, budget)
			if err != nil {
				budget.releaseRows(inputRows)
				return nil, err
			}
			budget.releaseRows(inputRows - len(rows))
			stream = &sliceQueryIterator{rows: rows, budget: budget}
			streamRoot.setIterator(stream)
			continue
		}
		stream = &whereQueryIterator{input: stream, tx: tx, clause: clause, params: params, budget: budget}
		streamRoot.setIterator(stream)
	}
	if predicate != nil {
		predicateWork := uint64(len(wherePredicateClauses(predicate)))
		stream = &filterQueryIterator{input: stream, budget: budget, eval: func(row queryRow) (bool, error) {
			if err := budget.check(predicateWork, 0); err != nil {
				return false, err
			}
			match, err := predicate.eval(row, params, budget)
			return match == predicateTrue, err
		}}
	}
	return stream, nil
}

func (it *limitQueryIterator) Next() (queryRow, bool, error) {
	for it.skip > 0 {
		_, ok, err := it.input.Next()
		if err != nil || !ok {
			return queryRow{}, ok, err
		}
		it.budget.releaseRows(1)
		it.skip--
	}
	if it.limit >= 0 && it.seen == it.limit {
		it.input.Close()
		return queryRow{}, false, nil
	}
	row, ok, err := it.input.Next()
	if ok {
		it.seen++
	}
	return row, ok, err
}

func collectQueryRows(it queryIterator, budget *queryBudget) ([]queryRow, error) {
	var rows []queryRow
	if !budget.residentSources {
		defer budget.sourceRows(func() []queryRow { return rows })()
	}
	if !budget.residentSources {
		defer budget.sourceRoot(func(visit func(any)) { visitIteratorSources(it, visit) })()
	}
	for {
		row, ok, err := it.Next()
		if err != nil {
			it.Close()
			return nil, err
		}
		if !ok {
			return rows, nil
		}
		rows = append(rows, row)
	}
}

type orderedQueryRow struct {
	row      queryRow
	sequence int
}

const queryTopKCandidateBytes = 128

// collectTopKRows retains only the SKIP+LIMIT rows needed for ordered pagination.
// Its caller releases the returned-row charge after rendering.
// Upstream expansion buffers and retained disk sources share the same budget.
func (plan *queryPlan) collectTopKRows(it queryIterator, skip, limit int, budget *queryBudget) ([]queryRow, error) {
	candidateLimit := skip + limit
	var candidates []orderedQueryRow
	if !budget.residentSources {
		defer budget.sourceRoot(func(visit func(any)) {
			for _, c := range candidates {
				visit(c.row)
			}
		})()
	}
	var candidateBytes uint64
	defer func() { budget.releaseTemporary(candidateBytes) }()
	for sequence := 0; ; sequence++ {
		if err := budget.check(0, 0); err != nil {
			return nil, err
		}
		row, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		if len(candidates) == cap(candidates) && len(candidates) < candidateLimit {
			capacity := cap(candidates)
			nextCapacity := 1
			if capacity != 0 {
				if capacity > candidateLimit-capacity {
					nextCapacity = candidateLimit
				} else {
					nextCapacity = capacity * 2
				}
			}
			nextBytes := uint64(nextCapacity) * queryTopKCandidateBytes
			if err := budget.chargeTemporary(nextBytes); err != nil {
				budget.releaseRows(1)
				return nil, err
			}
			expanded := make([]orderedQueryRow, len(candidates), nextCapacity)
			copy(expanded, candidates)
			candidates = expanded
			budget.releaseTemporary(candidateBytes)
			candidateBytes = nextBytes
		}
		candidates, err = plan.pushTopKRow(candidates, orderedQueryRow{row: row, sequence: sequence}, candidateLimit, budget)
		budget.releaseRows(1)
		if err != nil {
			return nil, err
		}
	}
	if err := sortQueryRows(candidates, func(left, right orderedQueryRow) (int, error) {
		return plan.compareOrderedQueryRowsWithBudget(left, right, budget)
	}, budget); err != nil {
		return nil, err
	}
	if err := budget.check(0, 0); err != nil {
		return nil, err
	}
	rowBytes := uint64(len(candidates)) * 128
	if err := budget.chargeTemporary(rowBytes); err != nil {
		return nil, err
	}
	rows := make([]queryRow, len(candidates))
	for index, candidate := range candidates {
		rows[index] = candidate.row
	}
	return rows, nil
}

func (plan *queryPlan) pushTopKRow(heap []orderedQueryRow, row orderedQueryRow, limit int, budget *queryBudget) ([]orderedQueryRow, error) {
	compare := func(left, right orderedQueryRow) (int, error) {
		if err := budget.check(1, 0); err != nil {
			return 0, err
		}
		return plan.compareOrderedQueryRowsWithBudget(left, right, budget)
	}
	if len(heap) < limit {
		heap = append(heap, row)
		for child := len(heap) - 1; child > 0; {
			parent := (child - 1) / 2
			comparison, err := compare(heap[child], heap[parent])
			if err != nil {
				return nil, err
			}
			if comparison <= 0 {
				break
			}
			heap[child], heap[parent] = heap[parent], heap[child]
			child = parent
		}
		return heap, nil
	}
	comparison, err := compare(row, heap[0])
	if err != nil {
		return nil, err
	}
	if comparison >= 0 {
		return heap, nil
	}
	heap[0] = row
	for parent := 0; ; {
		worst := parent
		for _, child := range [2]int{parent*2 + 1, parent*2 + 2} {
			if child >= len(heap) {
				continue
			}
			comparison, err := compare(heap[child], heap[worst])
			if err != nil {
				return nil, err
			}
			if comparison > 0 {
				worst = child
			}
		}
		if worst == parent {
			return heap, nil
		}
		heap[parent], heap[worst] = heap[worst], heap[parent]
		parent = worst
	}
}

type boundValue struct {
	Node     *store.NodeRecord
	Edge     *store.EdgeRecord
	Value    any
	HasValue bool
	Bound    bool
}

type valueExpr interface {
	eval(row queryRow, params map[string]any, budget *queryBudget) (any, error)
}

type literalExpr struct {
	Value any
}

type listLiteralExpr struct {
	Items []valueExpr
}

type mapLiteralExpr struct {
	Entries map[string]valueExpr
}

type paramExpr struct {
	Name string
}

type variableExpr struct {
	Name string
}

type propertyExpr struct {
	Var      string
	Property string
}

func (plan *queryPlan) newRow() queryRow {
	return queryRow{slots: make([]boundValue, len(plan.slots)), index: plan.slots}
}

func (row queryRow) get(name string) (boundValue, bool) {
	slot, ok := row.index[name]
	if !ok || !row.slots[slot].Bound {
		return boundValue{}, false
	}
	return row.slots[slot], true
}

func (row *queryRow) set(name string, value boundValue) {
	if slot, ok := row.index[name]; ok {
		value.Bound = true
		row.slots[slot] = value
	}
}

func normalizeQueryText(query string) string {
	query = strings.TrimSpace(query)
	if strings.HasSuffix(query, ";") {
		query = strings.TrimSpace(strings.TrimSuffix(query, ";"))
	}

	var normalized strings.Builder
	normalized.Grow(len(query))
	var quote byte
	pendingSpace := false
	for index := 0; index < len(query); index++ {
		char := query[index]
		if quote == 0 && isQuerySpace(char) {
			pendingSpace = normalized.Len() != 0
			continue
		}
		if pendingSpace {
			normalized.WriteByte(' ')
			pendingSpace = false
		}
		normalized.WriteByte(char)
		scanQueryString(query, index, &quote)
	}
	return normalized.String()
}

func isQuerySpace(char byte) bool {
	switch char {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	default:
		return false
	}
}

type bindingRole uint8

const (
	bindingNode bindingRole = iota + 1
	bindingEdge
	bindingValue
)

func (plan *queryPlan) validateBindings() error {
	bindings := map[string]bindingRole{}
	inherited := make(map[string]struct{}, len(plan.inherited))
	for _, name := range plan.inherited {
		inherited[name] = struct{}{}
	}
	internalSlots := make(map[string]struct{}, len(plan.inheritedSlots))
	for _, name := range plan.inheritedSlots {
		internalSlots[name] = struct{}{}
	}
	plan.slots = make(map[string]int)
	for _, name := range plan.inherited {
		if name == "" || (name[0] != 0 && !isQueryIdentifier(name)) {
			continue
		}
		if _, exists := plan.slots[name]; !exists {
			plan.slots[name] = len(plan.slots)
		}
	}
	for _, name := range plan.inheritedSlots {
		if name == "" {
			continue
		}
		if _, exists := plan.slots[name]; !exists {
			plan.slots[name] = len(plan.slots)
		}
	}
	bind := func(name string, role bindingRole) error {
		if name == "" {
			return nil
		}
		if name[0] != 0 && !isQueryIdentifier(name) {
			return fmt.Errorf("invalid binding %q", name)
		}
		if _, ok := inherited[name]; ok {
			if _, exists := plan.slots[name]; !exists {
				plan.slots[name] = len(plan.slots)
			}
			if inheritedRole, ok := plan.inheritedRoles[name]; ok && inheritedRole != role {
				return fmt.Errorf("binding %q has conflicting roles", name)
			}
			return nil
		}
		if existing, ok := bindings[name]; ok && existing != role {
			return fmt.Errorf("binding %q has conflicting roles", name)
		}
		bindings[name] = role
		if _, ok := plan.slots[name]; !ok {
			plan.slots[name] = len(plan.slots)
		}
		return nil
	}
	if plan.unwindClause != nil {
		for _, name := range valueExprBindings(plan.unwindClause.Expr) {
			if _, ok := inherited[name]; ok {
				if _, exists := plan.slots[name]; !exists {
					plan.slots[name] = len(plan.slots)
				}
				continue
			}
			return fmt.Errorf("unknown binding %q", name)
		}
		if err := bind(plan.unwindClause.Var, bindingValue); err != nil {
			return err
		}
	}
	if plan.createNode != nil {
		if err := bind(plan.createNode.Var, bindingNode); err != nil {
			return err
		}
	}
	createPatterns := slices.Clone(plan.createPatterns)
	if plan.createClause != nil {
		createPatterns = append(createPatterns, plan.createClause.Patterns...)
	}
	for _, pattern := range createPatterns {
		for _, node := range pattern.Nodes {
			if err := bind(node.Var, bindingNode); err != nil {
				return err
			}
		}
		for _, edge := range pattern.Edges {
			if err := bind(edge.EdgeVar, bindingEdge); err != nil {
				return err
			}
		}
	}
	for _, pattern := range plan.matchPatterns {
		switch pattern := pattern.(type) {
		case nodePattern:
			if err := bind(pattern.Var, bindingNode); err != nil {
				return err
			}
		case edgePattern:
			edgeRole := bindingEdge
			if pattern.VariableLength {
				edgeRole = bindingValue
			}
			for _, item := range []struct {
				name string
				role bindingRole
			}{{pattern.Left.Var, bindingNode}, {pattern.EdgeVar, edgeRole}, {pattern.Right.Var, bindingNode}} {
				if err := bind(item.name, item.role); err != nil {
					return err
				}
			}
		}
	}
	for _, scope := range plan.matchWhereScopes {
		for _, pb := range scope.pathBindings {
			if err := bind(pb.Var, bindingValue); err != nil {
				return err
			}
		}
	}
	require := func(name string, roles ...bindingRole) error {
		if inheritedRole, ok := plan.inheritedRoles[name]; ok {
			for _, allowed := range roles {
				if inheritedRole == allowed {
					return nil
				}
			}
			return fmt.Errorf("binding %q has incompatible role", name)
		}
		if _, ok := inherited[name]; ok {
			if _, exists := plan.slots[name]; !exists {
				plan.slots[name] = len(plan.slots)
			}
			return nil
		}
		if _, ok := internalSlots[name]; ok {
			// The value crossed the WITH boundary for internal use only.
			return fmt.Errorf("unknown binding %q", name)
		}
		role, ok := bindings[name]
		if !ok {
			return fmt.Errorf("unknown binding %q", name)
		}
		for _, allowed := range roles {
			if role == allowed {
				return nil
			}
		}
		return fmt.Errorf("binding %q has incompatible role", name)
	}
	requireExpr := func(expr valueExpr) error {
		for _, name := range valueExprBindings(expr) {
			if err := require(name, bindingNode, bindingEdge, bindingValue); err != nil {
				return err
			}
		}
		return nil
	}
	available := make(map[string]struct{}, len(plan.inherited)+len(plan.matchPatterns))
	for _, name := range plan.inherited {
		available[name] = struct{}{}
	}
	if plan.unwindClause != nil {
		available[plan.unwindClause.Var] = struct{}{}
	}
	validateScopedName := func(name string) error {
		if name == "" {
			return nil
		}
		if _, ok := available[name]; !ok {
			return fmt.Errorf("unknown binding %q", name)
		}
		return nil
	}
	validateScopedExpr := func(expr valueExpr) error {
		for _, name := range valueExprBindings(expr) {
			if err := validateScopedName(name); err != nil {
				return err
			}
		}
		return nil
	}
	for _, scope := range plan.matchWhereScopes {
		for _, pattern := range scope.patterns {
			switch pattern := pattern.(type) {
			case nodePattern:
				if pattern.Var != "" {
					available[pattern.Var] = struct{}{}
				}
			case edgePattern:
				for _, name := range []string{pattern.Left.Var, pattern.EdgeVar, pattern.Right.Var} {
					if name != "" {
						available[name] = struct{}{}
					}
				}
			}
		}
		for _, pb := range scope.pathBindings {
			if pb.Var != "" {
				available[pb.Var] = struct{}{}
			}
		}
		for _, clause := range scope.clauses {
			if err := validateScopedName(clause.Var); err != nil {
				return err
			}
			if err := validateScopedExpr(clause.Expr); err != nil {
				return err
			}
			if err := validateScopedExpr(clause.LeftExpr); err != nil {
				return err
			}
		}
		if predicateHasExists(scope.predicate) {
			roles := make(map[string]bindingRole, len(available))
			for name := range available {
				role := bindings[name]
				if role == 0 {
					role = plan.inheritedRoles[name]
				}
				if role == 0 {
					role = bindingValue
				}
				roles[name] = role
			}
			if err := validateExistsPredicateScope(scope.predicate, roles); err != nil {
				return err
			}
		}
		for _, clause := range wherePredicateClauses(scope.predicate) {
			if err := validateScopedName(clause.Var); err != nil {
				return err
			}
			if err := validateScopedExpr(clause.Expr); err != nil {
				return err
			}
			if err := validateScopedExpr(clause.LeftExpr); err != nil {
				return err
			}
		}
	}
	for _, pattern := range createPatterns {
		for _, node := range pattern.Nodes {
			for _, expr := range node.PropertyExprs {
				for _, name := range valueExprBindings(expr) {
					if name == node.Var {
						return fmt.Errorf("binding %q is not available while it is created", name)
					}
					if err := require(name, bindingNode, bindingEdge, bindingValue); err != nil {
						return err
					}
				}
			}
		}
		for _, edge := range pattern.Edges {
			for _, name := range []string{edge.Left.Var, edge.Right.Var} {
				if err := require(name, bindingNode); err != nil {
					return err
				}
			}
			for _, expr := range edge.PropertyExprs {
				for _, name := range valueExprBindings(expr) {
					if name == edge.EdgeVar {
						return fmt.Errorf("binding %q is not available while it is created", name)
					}
				}
				if err := requireExpr(expr); err != nil {
					return err
				}
			}
		}
	}
	for _, clause := range plan.whereClauses {
		if clause.Var != "" {
			if err := require(clause.Var, bindingNode, bindingEdge, bindingValue); err != nil {
				return err
			}
		}
		if err := requireExpr(clause.Expr); err != nil {
			return err
		}
		if err := requireExpr(clause.LeftExpr); err != nil {
			return err
		}
	}
	for _, clause := range wherePredicateClauses(plan.wherePredicate) {
		if clause.Var != "" {
			if err := require(clause.Var, bindingNode, bindingEdge, bindingValue); err != nil {
				return err
			}
		}
		if err := requireExpr(clause.Expr); err != nil {
			return err
		}
		if err := requireExpr(clause.LeftExpr); err != nil {
			return err
		}
	}
	if plan.mergeClause != nil {
		if err := plan.mergeClause.validate(bind, requireExpr); err != nil {
			return err
		}
	}
	assignments := plan.setClauses
	if plan.mergeClause != nil {
		assignments = append(slices.Clone(assignments), plan.mergeClause.OnCreate...)
		assignments = append(assignments, plan.mergeClause.OnMatch...)
	}
	for _, clause := range assignments {
		roles := []bindingRole{bindingNode, bindingEdge}
		if clause.Kind == setLabel {
			roles = []bindingRole{bindingNode}
		}
		if err := require(clause.Var, roles...); err != nil {
			return err
		}
		if err := requireExpr(clause.Expr); err != nil {
			return err
		}
	}
	if plan.createNode != nil {
		for _, expr := range plan.createNode.Props {
			for _, name := range valueExprBindings(expr) {
				if name == plan.createNode.Var {
					return fmt.Errorf("binding %q is not available while it is created", name)
				}
			}
			if err := requireExpr(expr); err != nil {
				return err
			}
		}
	}
	if plan.createClause != nil && len(plan.createClause.Patterns) == 0 {
		if err := require(plan.createClause.SourceVar, bindingNode); err != nil {
			return err
		}
		if err := require(plan.createClause.TargetVar, bindingNode); err != nil {
			return err
		}
		for _, expr := range plan.createClause.Props {
			if err := requireExpr(expr); err != nil {
				return err
			}
		}
		if err := bind(plan.createClause.EdgeVar, bindingEdge); err != nil {
			return err
		}
	}
	if plan.removeClause != nil {
		for _, item := range plan.removeClause.Items {
			if err := require(item.Var, bindingNode, bindingEdge); err != nil {
				return err
			}
		}
	}
	if plan.deleteClause != nil {
		for _, name := range plan.deleteClause.Vars {
			if err := require(name, bindingNode, bindingEdge); err != nil {
				return err
			}
		}
	}
	if plan.returnClause != nil {
		if plan.returnClause.CountAlias != "" && plan.returnClause.CountVar != "*" {
			if err := require(plan.returnClause.CountVar, bindingNode, bindingEdge, bindingValue); err != nil {
				return err
			}
		}
		for _, projection := range plan.returnClause.Projections {
			if projection.Kind == projectionExpr || projection.Kind == projectionAggregate {
				if projection.Expr == nil {
					continue
				}
				for _, name := range valueExprBindings(projection.Expr) {
					if err := require(name, bindingNode, bindingEdge, bindingValue); err != nil {
						return err
					}
				}
				continue
			}
			roles := []bindingRole{bindingNode, bindingEdge}
			if projection.Kind == projectionValue || projection.Kind == projectionProperty {
				roles = []bindingRole{bindingNode, bindingEdge, bindingValue}
			}
			if err := require(projection.Var, roles...); err != nil {
				return err
			}
		}
	}
	for _, clause := range plan.orderClauses {
		if clause.Var == "" {
			continue
		}
		if err := require(clause.Var, bindingNode, bindingEdge, bindingValue); err != nil {
			return err
		}
	}
	if plan.withClause != nil {
		clause := plan.withClause
		if clause.CountAlias != "" {
			if clause.CountVar != "*" {
				if err := require(clause.CountVar, bindingNode, bindingEdge, bindingValue); err != nil {
					return err
				}
			}
		}
		roles := make(map[string]bindingRole, len(clause.Projections))
		if clause.CountAlias != "" && clause.CountExported {
			roles[clause.CountAlias] = bindingValue
		}
		for _, projection := range clause.Projections {
			switch projection.Kind {
			case projectionValue, projectionProperty:
				if err := require(projection.Var, bindingNode, bindingEdge, bindingValue); err != nil {
					return err
				}
			case projectionBindingID:
				if err := require(projection.Var, bindingNode, bindingEdge); err != nil {
					return err
				}
			case projectionExpr, projectionAggregate:
				for _, name := range valueExprBindings(projection.Expr) {
					if err := require(name, bindingNode, bindingEdge, bindingValue); err != nil {
						return err
					}
				}
			}
			name := projectionSlotName(projection)
			if name == "" || strings.HasPrefix(name, "\x00with:") {
				// The item exports no name, so it cannot be referenced downstream.
				continue
			}
			role := bindingValue
			sourceName := projection.Var
			preservesEntity := projection.Kind == projectionValue
			if projection.Kind == projectionAggregate && (projection.Aggregate == aggregateMin || projection.Aggregate == aggregateMax) {
				if variable, ok := projection.Expr.(variableExpr); ok {
					sourceName = variable.Name
					preservesEntity = true
				}
			}
			if preservesEntity {
				if source, ok := bindings[sourceName]; ok {
					role = source
				} else if source, ok := plan.inheritedRoles[sourceName]; ok {
					role = source
				}
			}
			roles[name] = role
		}
		if predicateHasExists(plan.withWhere) {
			if err := validateExistsPredicateScope(plan.withWhere, roles); err != nil {
				return err
			}
		}
		projected := make(map[string]struct{}, len(clause.Projections))
		for _, name := range withOutputNames(clause) {
			projected[name] = struct{}{}
		}
		for _, item := range wherePredicateClauses(plan.withWhere) {
			if item.Var != "" {
				if _, ok := projected[item.Var]; !ok {
					return fmt.Errorf("unknown binding %q", item.Var)
				}
			}
			for _, name := range valueExprBindings(item.LeftExpr) {
				if _, ok := projected[name]; !ok {
					return fmt.Errorf("unknown binding %q", name)
				}
			}
			for _, name := range valueExprBindings(item.Expr) {
				if _, ok := projected[name]; !ok {
					return fmt.Errorf("unknown binding %q", name)
				}
			}
		}
		for _, order := range plan.withOrder {
			if order.Var == "" {
				continue
			}
			if _, ok := projected[order.Var]; !ok {
				return fmt.Errorf("unknown binding %q", order.Var)
			}
			for _, projection := range clause.Projections {
				if projection.Alias == order.Var && projection.Kind == projectionExpr {
					return errors.New("ORDER BY on a computed projection is not supported")
				}
			}
		}
		if plan.next != nil {
			plan.next.inheritedRoles = roles
		}
	}
	return nil
}

func valueExprBindings(expr valueExpr) []string {
	switch expr := expr.(type) {
	case nil, literalExpr, paramExpr:
		return nil
	case variableExpr:
		return []string{expr.Name}
	case propertyExpr:
		return []string{expr.Var}
	case listLiteralExpr:
		var names []string
		for _, item := range expr.Items {
			names = append(names, valueExprBindings(item)...)
		}
		return names
	case mapLiteralExpr:
		var names []string
		for _, entry := range expr.Entries {
			names = append(names, valueExprBindings(entry)...)
		}
		return names
	case callExpr:
		var names []string
		for _, arg := range expr.Args {
			names = append(names, valueExprBindings(arg)...)
		}
		return names
	case arithmeticExpr:
		return append(valueExprBindings(expr.Left), valueExprBindings(expr.Right)...)
	case subscriptExpr:
		names := valueExprBindings(expr.Target)
		names = append(names, valueExprBindings(expr.Index)...)
		names = append(names, valueExprBindings(expr.Start)...)
		names = append(names, valueExprBindings(expr.End)...)
		return names
	case caseExpr:
		names := valueExprBindings(expr.Subject)
		for _, branch := range expr.Whens {
			names = append(names, wherePredicateBindings(branch.Cond)...)
			names = append(names, valueExprBindings(branch.Val)...)
			names = append(names, valueExprBindings(branch.Then)...)
		}
		names = append(names, valueExprBindings(expr.Else)...)
		return names
	case listComprehensionExpr:
		names := valueExprBindings(expr.ListExpr)
		for _, n := range wherePredicateBindings(expr.Where) {
			if n != expr.Var {
				names = append(names, n)
			}
		}
		for _, n := range valueExprBindings(expr.MapExpr) {
			if n != expr.Var {
				names = append(names, n)
			}
		}
		return names
	case listPredicateExpr:
		names := valueExprBindings(expr.ListExpr)
		for _, n := range wherePredicateBindings(expr.Where) {
			if n != expr.Var {
				names = append(names, n)
			}
		}
		return names
	case mapProjectionExpr:
		names := []string{expr.Var}
		for _, item := range expr.Items {
			if !item.AllProps {
				names = append(names, valueExprBindings(item.Expr)...)
			}
		}
		return names
	case countSubqueryExpr:
		return nil
	default:
		panic("unsupported value expression")
	}
}

func wherePredicateBindings(pred wherePredicate) []string {
	switch p := pred.(type) {
	case nil:
		return nil
	case *whereClause:
		var names []string
		if p.Var != "" {
			names = append(names, p.Var)
		}
		names = append(names, valueExprBindings(p.LeftExpr)...)
		names = append(names, valueExprBindings(p.Expr)...)
		return names
	case booleanPredicate:
		var names []string
		for _, item := range p.Items {
			names = append(names, wherePredicateBindings(item)...)
		}
		return names
	case notPredicate:
		return wherePredicateBindings(p.Item)
	case *existsPredicate:
		return nil
	case listPredicateWhere:
		return valueExprBindings(p.Expr)
	default:
		return nil
	}
}

func (plan *queryPlan) mutates() bool {
	for current := plan; current != nil; current = current.next {
		if current.mutatesLocally() {
			return true
		}
		if current.union != nil {
			for _, branch := range current.union.branches {
				if branch.mutates() {
					return true
				}
			}
		}
	}
	return false
}

// mutatesLocally reports whether this part alone writes, which the per-part
// execution fast paths need.
func (plan *queryPlan) mutatesLocally() bool {
	return plan.createNode != nil || len(plan.createPatterns) != 0 || len(plan.setClauses) != 0 || plan.createClause != nil || plan.mergeClause != nil || plan.removeClause != nil || plan.deleteClause != nil
}

func (plan *queryPlan) execute(tx *Tx, params map[string]any, budget *queryBudget) (QueryResult, error) {
	previous := tx.queryBudget
	budget.activeTx = tx
	budget.params = params
	budget.residentSources = tx.graph.PageBase == nil
	budget.topologyOnly = plan.idOnlyTraversalEligible(tx)
	tx.queryBudget = budget
	defer func() {
		tx.queryBudget = previous
		budget.activeTx = nil
		budget.params = nil
		budget.existsStages = nil
		budget.closeSources()
	}()
	if plan.union != nil {
		return plan.union.execute(tx, params, budget)
	}
	return plan.executeWithInput(tx, params, budget, nil)
}

func (plan *queryPlan) usesTopK(skip, limit int) bool {
	return plan.returnClause != nil && plan.next == nil && !plan.mutates() && len(plan.orderClauses) != 0 && !plan.returnClause.Distinct && plan.returnClause.CountAlias == "" && !plan.returnClause.hasAggregates() && plan.limitExpr != nil && limit != 0 && skip <= int(^uint(0)>>1)-limit
}

// executeWithInput runs one query part over the rows produced by a preceding
// WITH part and either hands the projection to plan.next or renders the result.
func (plan *queryPlan) executeWithInput(tx *Tx, params map[string]any, budget *queryBudget, input []queryRow) (QueryResult, error) {
	if budget.vectorNamespace != nil {
		namespace, err := resolveVectorNamespace(tx.graph, budget.vectorNamespace)
		if err != nil {
			return QueryResult{}, err
		}
		budget.vectorNamespace = namespace
		if err := plan.validateQueryVectorNamespace(*namespace); err != nil {
			return QueryResult{}, err
		}
	}
	params, paramBytes, err := normalizeQueryParamsWithBudget(params, budget)
	if err != nil {
		return QueryResult{}, err
	}
	defer budget.releaseTemporary(paramBytes)
	skip, err := paginationValue("SKIP", plan.skipExpr, params)
	if err != nil {
		return QueryResult{}, err
	}
	limit, err := paginationValue("LIMIT", plan.limitExpr, params)
	if err != nil {
		return QueryResult{}, err
	}
	rows := input
	rowRoot := budget.rowSources(rows)
	defer rowRoot.close(budget)
	if rows == nil {
		rows = []queryRow{plan.newRow()}
		if err := budget.chargeRows(len(rows)); err != nil {
			return QueryResult{}, err
		}
	}
	rowRoot.setRows(rows)
	var stream queryIterator = &sliceQueryIterator{rows: rows, budget: budget}
	defer func() { stream.Close() }()
	streamRoot := budget.iteratorSources(stream)
	defer streamRoot.close(budget)
	if plan.unwindClause != nil {
		nextRows, err := plan.unwindClause.apply(rows, params, budget)
		if err != nil {
			return QueryResult{}, err
		}
		if err := budget.transferRows(len(rows), len(nextRows)); err != nil {
			return QueryResult{}, err
		}
		rows = nextRows
		rowRoot.setRows(rows)
		stream = &sliceQueryIterator{rows: rows, budget: budget}
		streamRoot.setIterator(stream)
	}
	patterns, err := plan.orderedMatchPatterns(tx, params, budget)
	if err != nil {
		return QueryResult{}, err
	}
	searchCandidate, err := plan.searchCandidate(tx, patterns, params, limit, skip, budget)
	if err != nil {
		return QueryResult{}, err
	}
	match := stream
	matchRoot := budget.iteratorSources(match)
	defer matchRoot.close(budget)
	if len(plan.matchWhereScopes) > 1 || plan.hasOptionalMatch() {
		for _, scope := range plan.matchWhereScopes {
			// Index lookup may prune candidates from the predicates attached to
			// this MATCH only. Later scope predicates must not suppress errors
			// that an earlier scope would raise while evaluating its rows.
			scopePlan := *plan
			scopePlan.whereClauses = scope.clauses
			scopePlan.wherePredicate = scope.predicate
			if scope.optional {
				optional := newOptionalMatchPattern(&scopePlan, scope, params, limit, skip)
				match = newPatternQueryIterator(&scopePlan, tx, match, optional, params, limit, skip, budget, nil)
				matchRoot.setIterator(match)
			} else {
				for _, pattern := range scope.patterns {
					match = newPatternQueryIterator(&scopePlan, tx, match, pattern, params, limit, skip, budget, nil)
					matchRoot.setIterator(match)
				}
				if len(scope.pathBindings) != 0 {
					match = newPathBindingIterator(match, tx, scope.pathBindings, budget)
					matchRoot.setIterator(match)
				}
				match, err = applyWhereQueryStream(match, tx, params, budget, scope.clauses, scope.predicate)
				matchRoot.setIterator(match)
				if err != nil {
					return QueryResult{}, err
				}
			}
		}
	} else {
		for _, pattern := range patterns {
			var candidate *querySearchCandidate
			if searchCandidate != nil {
				if node, ok := pattern.(nodePattern); ok && node.Var == searchCandidate.variable {
					candidate = searchCandidate
					searchCandidate = nil
				}
			}
			match = newPatternQueryIterator(plan, tx, match, pattern, params, limit, skip, budget, candidate)
			matchRoot.setIterator(match)
		}
		clauses, predicate := plan.whereClauses, plan.wherePredicate
		if len(plan.matchWhereScopes) == 1 {
			clauses, predicate = plan.matchWhereScopes[0].clauses, plan.matchWhereScopes[0].predicate
			if len(plan.matchWhereScopes[0].pathBindings) != 0 {
				match = newPathBindingIterator(match, tx, plan.matchWhereScopes[0].pathBindings, budget)
				matchRoot.setIterator(match)
			}
		}
		match, err = applyWhereQueryStream(match, tx, params, budget, clauses, predicate)
		matchRoot.setIterator(match)
		if err != nil {
			return QueryResult{}, err
		}
	}
	stream = match
	streamRoot.setIterator(stream)
	if plan.returnClause != nil && input == nil && plan.next == nil && !plan.mutates() && len(plan.orderClauses) == 0 && !plan.returnClause.Distinct && plan.returnClause.CountAlias == "" && !plan.returnClause.hasAggregates() {
		iteratorLimit := limit
		if plan.limitExpr == nil {
			iteratorLimit = -1
		}
		return plan.returnClause.renderIterator(&limitQueryIterator{input: stream, skip: skip, limit: iteratorLimit, budget: budget}, params, budget)
	}
	if input == nil && plan.usesTopK(skip, limit) {
		rows, err := plan.collectTopKRows(stream, skip, limit, budget)
		if err != nil {
			return QueryResult{}, err
		}
		defer budget.releaseRows(len(rows))
		result, err := plan.returnClause.render(rows, params, budget)
		if err != nil {
			return QueryResult{}, err
		}
		if skip > len(result.Rows) {
			skip = len(result.Rows)
		}
		result.Rows = result.Rows[skip:]
		return result, nil
	}
	rows, err = collectQueryRows(stream, budget)
	rowRoot.setRows(rows)
	if err != nil {
		return QueryResult{}, err
	}
	defer func() { budget.releaseRows(len(rows)) }()

	if plan.mergeClause != nil {
		nextRows, err := plan.mergeClause.apply(tx, rows, params, budget)
		if err != nil {
			return QueryResult{}, err
		}
		budget.releaseRows(len(rows))
		rows = nextRows
		rowRoot.setRows(rows)
	}
	if len(plan.createPatterns) != 0 {
		if err := applyCreatePatterns(tx, rows, params, plan.createPatterns, budget); err != nil {
			return QueryResult{}, err
		}
	}
	if plan.createNode != nil {
		nextRows, err := plan.createNode.apply(tx, rows, params, budget)
		if err != nil {
			return QueryResult{}, err
		}
		if err := budget.transferRows(len(rows), len(nextRows)); err != nil {
			return QueryResult{}, err
		}
		rows = nextRows
		rowRoot.setRows(rows)
	}
	if plan.createClause != nil {
		if err := plan.createClause.apply(tx, rows, params, budget); err != nil {
			return QueryResult{}, err
		}
	}
	for _, clause := range plan.setClauses {
		if err := clause.apply(tx, rows, params, budget); err != nil {
			return QueryResult{}, err
		}
	}
	if plan.removeClause != nil {
		if err := plan.removeClause.apply(tx, rows, budget); err != nil {
			return QueryResult{}, err
		}
	}
	if plan.deleteClause != nil {
		if err := plan.deleteClause.apply(tx, rows, budget); err != nil {
			return QueryResult{}, err
		}
	}
	if plan.mutates() {
		for index := range rows {
			if err := refreshRowBindings(tx, &rows[index], budget); err != nil {
				return QueryResult{}, err
			}
		}
	}
	if plan.withClause != nil {
		projected, err := plan.withClause.projectRows(rows, plan, params, budget)
		if err != nil {
			return QueryResult{}, err
		}
		if plan.next == nil {
			return QueryResult{}, errors.New("WITH must be followed by another clause")
		}
		stream.Close()
		match = nil
		matchRoot.setIterator(nil)
		input = nil
		rows = nil
		rowRoot.setRows(nil)
		unroot := budget.sourceRows(func() []queryRow { return projected })
		defer unroot()
		if err := budget.sweepSources(); err != nil {
			return QueryResult{}, err
		}
		unroot()
		return plan.next.executeWithInput(tx, params, budget, projected)
	}

	if plan.returnClause == nil {
		return QueryResult{}, nil
	}
	if plan.returnClause.hasAggregates() {
		aggregateLimit := -1
		if plan.limitExpr != nil {
			aggregateLimit = limit
		}
		return plan.returnClause.renderAggregates(rows, params, plan.orderClauses, skip, aggregateLimit, budget)
	}
	if len(plan.orderClauses) != 0 {
		if err := sortQueryRows(rows, func(left, right queryRow) (int, error) {
			return plan.compareOrderedRowsWithBudget(left, right, budget)
		}, budget); err != nil {
			return QueryResult{}, err
		}
	}
	result, err := plan.returnClause.render(rows, params, budget)
	if err != nil {
		return QueryResult{}, err
	}
	if plan.returnClause.Distinct {
		result.Rows, err = distinctResultRows(result.Columns, result.Rows, budget)
		if err != nil {
			return QueryResult{}, err
		}
	}
	if skip > len(result.Rows) {
		skip = len(result.Rows)
	}
	result.Rows = result.Rows[skip:]
	if plan.limitExpr != nil && len(result.Rows) > limit {
		result.Rows = result.Rows[:limit]
	}
	return result, nil
}

func (plan *queryPlan) validateQueryVectorNamespace(namespace store.VectorNamespace) error {
	validate := func(clause *whereClause) error {
		if clause == nil || clause.Kind != whereVector {
			return nil
		}
		if clause.Property != namespace.Property {
			return fmt.Errorf("%w: vector property %q does not match namespace property %q", ErrInvalidArgument, clause.Property, namespace.Property)
		}
		for _, pattern := range plan.matchPatterns {
			edge, ok := pattern.(edgePattern)
			if ok && edge.EdgeVar == clause.Var {
				return fmt.Errorf("%w: vector namespace cannot be used with edge binding %q", ErrInvalidArgument, clause.Var)
			}
		}
		return nil
	}
	for _, clause := range plan.whereClauses {
		if err := validate(clause); err != nil {
			return err
		}
	}
	for _, clause := range wherePredicateClauses(plan.wherePredicate) {
		if err := validate(clause); err != nil {
			return err
		}
	}
	return nil
}

// orderedMatchPatterns keeps each connected path in source order and only
// changes the order of independent read-only components with explicit sorting.
func (plan *queryPlan) orderedMatchPatterns(tx *Tx, params map[string]any, budgets ...*queryBudget) ([]matchPattern, error) {
	var budget *queryBudget
	if len(budgets) != 0 {
		budget = budgets[0]
	}
	// A directed ID seek already preserves source order; avoid cardinality scans
	// solely to rediscover that same selective start before final sorting.
	if _, found, err := plan.directedTraversalAnchor(tx, params, budget); err != nil {
		return nil, err
	} else if found {
		return plan.matchPatterns, nil
	}
	if plan.unwindClause != nil || plan.mutates() || len(plan.matchWhereScopes) > 1 || plan.hasOptionalMatch() || len(plan.orderClauses) == 0 || plan.skipExpr != nil || plan.limitExpr != nil || len(plan.matchPatterns) == 0 {
		return plan.matchPatterns, nil
	}
	search, err := plan.hasSearchPatternClause(budget)
	if err != nil {
		return nil, err
	}
	if search {
		return plan.matchPatterns, nil
	}
	missing, err := plan.hasMissingPatternParam(tx, params, budget)
	if err != nil {
		return nil, err
	}
	if missing {
		return plan.matchPatterns, nil
	}
	unsafeID, err := plan.hasUnsafeBindingNodeID(params, budget)
	if err != nil {
		return nil, err
	}
	if unsafeID {
		return plan.matchPatterns, nil
	}
	type component struct {
		patterns []matchPattern
		estimate int
		first    int
	}
	components := make([]component, 0, len(plan.matchPatterns))
	for index, pattern := range plan.matchPatterns {
		if err := checkPlanningBudget(budget); err != nil {
			return nil, err
		}
		components = append(components, component{patterns: []matchPattern{pattern}, first: index})
	}
	for i := 0; i < len(components); i++ {
		for j := i + 1; j < len(components); {
			if err := checkPlanningBudget(budget); err != nil {
				return nil, err
			}
			overlap := false
			for _, left := range components[i].patterns {
				for _, right := range components[j].patterns {
					if err := checkPlanningBudget(budget); err != nil {
						return nil, err
					}
					overlap = overlap || bindingsOverlap(patternBindings(left), patternBindings(right))
				}
			}
			if !overlap {
				j++
				continue
			}
			components[i].patterns = append(components[i].patterns, components[j].patterns...)
			components = append(components[:j], components[j+1:]...)
		}
	}
	// A single component has no peer to rank. Avoid its unused cardinality
	// scans, while leaving connected-path planning and its source order intact.
	if len(components) > 1 {
		for i := range components {
			nodeCount, err := tx.graph.NodeCountContext(queryScanContext(budget))
			if err != nil {
				return nil, err
			}
			edgeCount, err := tx.graph.EdgeCountContext(queryScanContext(budget))
			if err != nil {
				return nil, err
			}
			components[i].estimate = int(min(saturatingAdd(nodeCount, edgeCount), uint64(^uint(0)>>1)))
			for _, pattern := range components[i].patterns {
				estimate, err := plan.patternCardinalityWithBudget(tx, pattern, params, budget)
				if err != nil {
					return nil, err
				}
				if estimate < components[i].estimate {
					components[i].estimate = estimate
				}
			}
		}
	}
	// Component construction is already quadratic. Keep the final stable sort
	// equally bounded by the shared query budget rather than hiding work in the
	// standard library sorter.
	for index := 1; index < len(components); index++ {
		current := components[index]
		position := index
		for position > 0 {
			if err := checkPlanningBudget(budget); err != nil {
				return nil, err
			}
			left := components[position-1]
			if left.estimate < current.estimate || (left.estimate == current.estimate && left.first <= current.first) {
				break
			}
			components[position] = left
			position--
		}
		components[position] = current
	}
	ordered := make([]matchPattern, 0, len(plan.matchPatterns))
	for _, component := range components {
		patterns, reordered, err := plan.orderedConnectedPathPatterns(tx, component.patterns, params, budget)
		if err != nil {
			return nil, err
		}
		if reordered {
			ordered = append(ordered, patterns...)
			continue
		}
		ordered = append(ordered, component.patterns...)
	}
	return ordered, nil
}

func (plan *queryPlan) hasSearchPatternClause(budget *queryBudget) (bool, error) {
	for _, clause := range plan.whereClauses {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		if clause.Kind == whereVector || clause.Kind == whereFTS {
			return true, nil
		}
	}
	return false, nil
}

// orderedConnectedPathPatterns seeds a simple path with its most selective
// node. The executor already traverses directed edges from either bound
// endpoint, so emitting that seed before the path edges is sufficient; no
// iterator or edge semantics need to change.
func (plan *queryPlan) orderedConnectedPathPatterns(tx *Tx, patterns []matchPattern, params map[string]any, budget *queryBudget) ([]matchPattern, bool, error) {
	total, err := plan.connectedPathOrderIsTotal(patterns, budget)
	if err != nil {
		return nil, false, err
	}
	dynamic, err := connectedPathHasDynamicProperties(patterns, budget)
	if err != nil {
		return nil, false, err
	}
	if !total || dynamic {
		return nil, false, nil
	}
	type edgeItem struct {
		pattern  edgePattern
		index    int
		estimate int
	}
	edges := make([]edgeItem, 0, len(patterns))
	nodes := map[string]nodePattern{}
	nodeOrder := make([]string, 0, len(patterns)+1)
	adjacent := map[string][]int{}
	addNode := func(node nodePattern) bool {
		if node.Var == "" {
			return false
		}
		if _, exists := nodes[node.Var]; !exists {
			nodes[node.Var] = node
			nodeOrder = append(nodeOrder, node.Var)
		}
		return true
	}
	for index, item := range patterns {
		if err := checkPlanningBudget(budget); err != nil {
			return nil, false, err
		}
		edge, ok := item.(edgePattern)
		if !ok || edge.VariableLength || !addNode(edge.Left) || !addNode(edge.Right) {
			return nil, false, nil
		}
		estimate, err := plan.patternCardinalityWithBudget(tx, edge, params, budget)
		if err != nil {
			return nil, false, err
		}
		edgeIndex := len(edges)
		edges = append(edges, edgeItem{pattern: edge, index: index, estimate: estimate})
		adjacent[edge.Left.Var] = append(adjacent[edge.Left.Var], edgeIndex)
		adjacent[edge.Right.Var] = append(adjacent[edge.Right.Var], edgeIndex)
	}
	if len(edges) == 0 || len(nodes) != len(edges)+1 {
		return nil, false, nil
	}
	for _, name := range nodeOrder {
		if err := checkPlanningBudget(budget); err != nil {
			return nil, false, err
		}
		degree := len(adjacent[name])
		if degree == 0 || degree > 2 {
			return nil, false, nil
		}
	}

	seed := nodeOrder[0]
	seedEstimate, seedDegree, err := plan.nodeSeedEstimate(tx, nodes[seed], params, budget)
	if err != nil {
		return nil, false, err
	}
	for _, name := range nodeOrder[1:] {
		estimate, degree, err := plan.nodeSeedEstimate(tx, nodes[name], params, budget)
		if err != nil {
			return nil, false, err
		}
		if estimate < seedEstimate || (estimate == seedEstimate && degree < seedDegree) {
			seed, seedEstimate, seedDegree = name, estimate, degree
		}
	}
	// This is an endpoint-cardinality heuristic. Do not add a synthetic scan
	// unless its seed is more selective than the source edge scan it replaces.
	if seedEstimate >= edges[0].estimate {
		return nil, false, nil
	}

	ordered := make([]matchPattern, 0, len(edges)+1)
	ordered = append(ordered, nodes[seed])
	bound := map[string]struct{}{seed: {}}
	used := make([]bool, len(edges))
	for range edges {
		candidate := -1
		for index, edge := range edges {
			if err := checkPlanningBudget(budget); err != nil {
				return nil, false, err
			}
			if used[index] {
				continue
			}
			_, leftBound := bound[edge.pattern.Left.Var]
			_, rightBound := bound[edge.pattern.Right.Var]
			if !leftBound && !rightBound {
				continue
			}
			if candidate < 0 || edge.estimate < edges[candidate].estimate || (edge.estimate == edges[candidate].estimate && edge.index < edges[candidate].index) {
				candidate = index
			}
		}
		if candidate < 0 {
			return nil, false, nil
		}
		edge := edges[candidate]
		used[candidate] = true
		bound[edge.pattern.Left.Var] = struct{}{}
		bound[edge.pattern.Right.Var] = struct{}{}
		ordered = append(ordered, edge.pattern)
	}
	return ordered, true, nil
}

func (plan *queryPlan) nodeSeedEstimate(tx *Tx, node nodePattern, params map[string]any, budget *queryBudget) (int, int, error) {
	if err := checkPlanningBudget(budget); err != nil {
		return 0, 0, err
	}
	estimate, err := plan.patternCardinalityWithBudget(tx, node, params, budget)
	if err != nil {
		return 0, 0, err
	}
	id, known, err := plan.bindingNodeID(node.Var, params)
	if err != nil || !known {
		return estimate, int(^uint(0) >> 1), err
	}
	// Exact node IDs have one candidate. Their first expansion cost is the
	// adjacency cardinality, used only to break equal seed estimates. Page
	// counts are streamed and charged to the query budget.
	outgoing, err := tx.graph.OutgoingCountContext(queryScanContext(budget), id, queryScanCharge(budget))
	if err != nil {
		return 0, 0, err
	}
	incoming, err := tx.graph.IncomingCountContext(queryScanContext(budget), id, queryScanCharge(budget))
	if err != nil {
		return 0, 0, err
	}
	degree := int(min(saturatingAdd(outgoing, incoming), uint64(^uint(0)>>1)))
	return min(estimate, 1), degree, nil
}

func connectedPathHasDynamicProperties(patterns []matchPattern, budget *queryBudget) (bool, error) {
	static := func(properties map[string]valueExpr) (bool, error) {
		for _, expr := range properties {
			if err := checkPlanningBudget(budget); err != nil {
				return false, err
			}
			switch expr.(type) {
			case literalExpr, paramExpr:
			default:
				return true, nil
			}
		}
		return false, nil
	}
	for _, item := range patterns {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		edge, ok := item.(edgePattern)
		if !ok {
			return true, nil
		}
		for _, properties := range []map[string]valueExpr{edge.Left.PropertyExprs, edge.PropertyExprs, edge.Right.PropertyExprs} {
			dynamic, err := static(properties)
			if err != nil || dynamic {
				return dynamic, err
			}
		}
	}
	return false, nil
}

// The stable ORDER BY fallback only compares the lowest bound ID, which is
// insufficient to preserve tied fan-out rows after a path reorder. Require an
// explicit unique ID key for every user-visible path binding instead.
func (plan *queryPlan) connectedPathOrderIsTotal(patterns []matchPattern, budget *queryBudget) (bool, error) {
	orderedIDs := map[string]struct{}{}
	for _, clause := range plan.orderClauses {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		if clause.Kind == projectionBindingID {
			orderedIDs[clause.Var] = struct{}{}
		}
	}
	for _, item := range patterns {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		edge, ok := item.(edgePattern)
		if !ok {
			return false, nil
		}
		for _, name := range []string{edge.Left.Var, edge.EdgeVar, edge.Right.Var} {
			if name == "" || name[0] == 0 {
				continue
			}
			if _, exists := orderedIDs[name]; !exists {
				return false, nil
			}
		}
	}
	return true, nil
}

func (plan *queryPlan) hasMissingPatternParam(tx *Tx, params map[string]any, budget *queryBudget) (bool, error) {
	hasNode := func(pattern nodePattern, clause *whereClause) bool {
		if pattern.Var != clause.Var {
			return false
		}
		if clause.Kind == whereBindingID {
			return true
		}
		if clause.Kind != whereEquals {
			return false
		}
		for _, label := range pattern.Labels {
			if tx.graph.NodeProperties.Has(store.PropertyIndexDefinition{Scope: label, Property: clause.Property}) {
				return true
			}
		}
		return false
	}
	for _, clause := range plan.whereClauses {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		missing, err := missingValueExprParam(clause.Expr, params, budget)
		if err != nil {
			return false, err
		}
		if !missing {
			continue
		}
		if clause.Kind == whereBindingID {
			for _, item := range plan.matchPatterns {
				if err := checkPlanningBudget(budget); err != nil {
					return false, err
				}
				switch pattern := item.(type) {
				case nodePattern:
					if hasNode(pattern, clause) {
						return true, nil
					}
				case edgePattern:
					if hasNode(pattern.Left, clause) || hasNode(pattern.Right, clause) {
						return true, nil
					}
				}
			}
			continue
		}
		if clause.Kind != whereEquals {
			continue
		}
		for _, item := range plan.matchPatterns {
			if err := checkPlanningBudget(budget); err != nil {
				return false, err
			}
			switch pattern := item.(type) {
			case nodePattern:
				if hasNode(pattern, clause) {
					return true, nil
				}
			case edgePattern:
				if hasNode(pattern.Left, clause) || hasNode(pattern.Right, clause) {
					return true, nil
				}
				if pattern.EdgeVar == clause.Var && tx.graph.EdgeProperties.Has(store.PropertyIndexDefinition{Scope: pattern.EdgeType, Property: clause.Property}) {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func missingValueExprParam(expr valueExpr, params map[string]any, budget *queryBudget) (bool, error) {
	if err := checkPlanningBudget(budget); err != nil {
		return false, err
	}
	switch expr := expr.(type) {
	case paramExpr:
		_, exists := params[expr.Name]
		return !exists, nil
	case listLiteralExpr:
		for _, item := range expr.Items {
			missing, err := missingValueExprParam(item, params, budget)
			if err != nil || missing {
				return missing, err
			}
		}
	case mapLiteralExpr:
		for _, entry := range expr.Entries {
			missing, err := missingValueExprParam(entry, params, budget)
			if err != nil || missing {
				return missing, err
			}
		}
	case arithmeticExpr:
		for _, operand := range []valueExpr{expr.Left, expr.Right} {
			missing, err := missingValueExprParam(operand, params, budget)
			if err != nil || missing {
				return missing, err
			}
		}
	case callExpr:
		for _, arg := range expr.Args {
			missing, err := missingValueExprParam(arg, params, budget)
			if err != nil || missing {
				return missing, err
			}
		}
	case subscriptExpr:
		for _, sub := range []valueExpr{expr.Target, expr.Index, expr.Start, expr.End} {
			missing, err := missingValueExprParam(sub, params, budget)
			if err != nil || missing {
				return missing, err
			}
		}
	case caseExpr:
		if missing, err := missingValueExprParam(expr.Subject, params, budget); err != nil || missing {
			return missing, err
		}
		for _, branch := range expr.Whens {
			for _, sub := range []valueExpr{branch.Val, branch.Then} {
				if missing, err := missingValueExprParam(sub, params, budget); err != nil || missing {
					return missing, err
				}
			}
		}
		if missing, err := missingValueExprParam(expr.Else, params, budget); err != nil || missing {
			return missing, err
		}
	case listComprehensionExpr:
		for _, sub := range []valueExpr{expr.ListExpr, expr.MapExpr} {
			if missing, err := missingValueExprParam(sub, params, budget); err != nil || missing {
				return missing, err
			}
		}
	case listPredicateExpr:
		if missing, err := missingValueExprParam(expr.ListExpr, params, budget); err != nil || missing {
			return missing, err
		}
	case mapProjectionExpr:
		for _, item := range expr.Items {
			if !item.AllProps {
				if missing, err := missingValueExprParam(item.Expr, params, budget); err != nil || missing {
					return missing, err
				}
			}
		}
	}
	return false, nil
}

// Keep source traversal when an exact ID is invalid. A synthetic node seed
// would otherwise report the ID error before an empty path can short-circuit.
func (plan *queryPlan) hasUnsafeBindingNodeID(params map[string]any, budget *queryBudget) (bool, error) {
	for _, clause := range plan.whereClauses {
		if err := checkPlanningBudget(budget); err != nil {
			return false, err
		}
		if clause.Kind != whereBindingID {
			continue
		}
		switch clause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		value, err := clause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return true, nil
		}
		if _, ok := normalizeInt64(value); !ok {
			return true, nil
		}
	}
	return false, nil
}

func checkPlanningBudget(budget *queryBudget) error {
	if budget == nil {
		return nil
	}
	return budget.check(1, 0)
}

func queryScanContext(budget *queryBudget) context.Context {
	if budget == nil {
		return context.Background()
	}
	if budget.residentSources {
		return budget.ctx
	}
	if budget.sourceContext == nil {
		budget.sourceContext = store.WithPageReadBudget(budget.ctx, budget)
	}
	return budget.sourceContext
}

func queryTypedScanContext(budget *queryBudget) context.Context {
	if budget == nil {
		return context.Background()
	}
	return store.WithPageReadBudget(queryScanContext(budget), budget)
}

func queryScanCharge(budget *queryBudget) func() error {
	if budget == nil {
		return nil
	}
	return func() error { return budget.check(1, 0) }
}

func patternBindings(pattern matchPattern) []string {
	switch pattern := pattern.(type) {
	case nodePattern:
		if pattern.Var == "" {
			return nil
		}
		return []string{pattern.Var}
	case edgePattern:
		bindings := make([]string, 0, 3)
		for _, name := range []string{pattern.Left.Var, pattern.EdgeVar, pattern.Right.Var} {
			if name != "" {
				bindings = append(bindings, name)
			}
		}
		return bindings
	default:
		return nil
	}
}

func bindingsOverlap(left, right []string) bool {
	for _, l := range left {
		if slices.Contains(right, l) {
			return true
		}
	}
	return false
}

func (plan *queryPlan) patternCardinality(tx *Tx, pattern matchPattern, params map[string]any) (int, error) {
	return plan.patternCardinalityWithBudget(tx, pattern, params, nil)
}

func (plan *queryPlan) patternCardinalityWithBudget(tx *Tx, pattern matchPattern, params map[string]any, budget *queryBudget) (int, error) {
	nodeCount, err := tx.graph.NodeCountContext(queryScanContext(budget))
	if err != nil {
		return 0, err
	}
	edgeCount, err := tx.graph.EdgeCountContext(queryScanContext(budget))
	if err != nil {
		return 0, err
	}
	cardinality := int(min(saturatingAdd(nodeCount, edgeCount), uint64(^uint(0)>>1)))
	consider := func(value int) {
		if value < cardinality {
			cardinality = value
		}
	}
	propertyCardinality := func(indexes store.PropertyIndexes, definition store.PropertyIndexDefinition, expr valueExpr) error {
		if err := checkPlanningBudget(budget); err != nil {
			return err
		}
		if !indexes.Has(definition) {
			return nil
		}
		switch expr.(type) {
		case literalExpr, paramExpr:
		default:
			return nil
		}
		if param, ok := expr.(paramExpr); ok {
			if _, exists := params[param.Name]; !exists {
				return nil
			}
		}
		value, err := expr.eval(queryRow{}, params, nil)
		if err != nil {
			return err
		}
		if hasNestedNumericValue(value) {
			return nil
		}
		count, found, err := indexes.CardinalityContext(queryScanContext(budget), definition, value, queryScanCharge(budget))
		if err != nil {
			return err
		}
		if found {
			if alternate, ok := alternateNumericIndexValue(value); ok {
				more, found, err := indexes.CardinalityContext(queryScanContext(budget), definition, alternate, queryScanCharge(budget))
				if err != nil {
					return err
				}
				if found {
					count += more
				}
			}
			consider(count)
		}
		return nil
	}
	whereCardinality := func(indexes store.PropertyIndexes, scope, variable string) error {
		for _, clause := range plan.whereClauses {
			if err := checkPlanningBudget(budget); err != nil {
				return err
			}
			if clause.Kind != whereEquals || clause.Var != variable {
				continue
			}
			if err := propertyCardinality(indexes, store.PropertyIndexDefinition{Scope: scope, Property: clause.Property}, clause.Expr); err != nil {
				return err
			}
		}
		return nil
	}
	switch pattern := pattern.(type) {
	case nodePattern:
		for _, label := range pattern.Labels {
			if err := checkPlanningBudget(budget); err != nil {
				return 0, err
			}
			count, err := tx.graph.LabelCountContext(queryScanContext(budget), label, queryScanCharge(budget))
			if err != nil {
				return 0, err
			}
			consider(int(min(count, uint64(^uint(0)>>1))))
		}
		for _, label := range pattern.Labels {
			if err := checkPlanningBudget(budget); err != nil {
				return 0, err
			}
			if err := whereCardinality(tx.graph.NodeProperties, label, pattern.Var); err != nil {
				return 0, err
			}
		}
	case edgePattern:
		if pattern.EdgeType != "" {
			count, err := tx.graph.EdgeTypeCountContext(queryScanContext(budget), pattern.EdgeType, queryScanCharge(budget))
			if err != nil {
				return 0, err
			}
			consider(int(min(count, uint64(^uint(0)>>1))))
		}
		if err := whereCardinality(tx.graph.EdgeProperties, pattern.EdgeType, pattern.EdgeVar); err != nil {
			return 0, err
		}
	}
	return cardinality, nil
}

func normalizeQueryParams(params map[string]any) (map[string]any, error) {
	normalized, _, err := normalizeQueryParamsWithBudget(params, nil)
	return normalized, err
}

func normalizeQueryParamsWithBudget(params map[string]any, budget *queryBudget) (map[string]any, uint64, error) {
	if len(params) == 0 {
		return nil, 0, nil
	}
	var bytes uint64
	reserve := func(count uint64) error {
		if budget == nil {
			return nil
		}
		if err := budget.check(1, 0); err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		if err := budget.chargeTemporary(count); err != nil {
			return err
		}
		bytes = saturatingAdd(bytes, count)
		return nil
	}
	if err := reserve(uint64(len(params)) * 32); err != nil {
		return nil, 0, err
	}
	normalized := make(map[string]any, len(params))
	for name, value := range params {
		value, err := store.NormalizeValueWithReserve(value, reserve)
		if err != nil {
			if budget != nil {
				budget.releaseTemporary(bytes)
			}
			return nil, 0, fmt.Errorf("invalid query parameter %q: %w", name, err)
		}
		normalized[name] = value
	}
	return normalized, bytes, nil
}

func (tx *Tx) queryIndexUpserts(nodes bool, budget *queryBudget) (map[uint64]struct{}, uint64, error) {
	if tx.changes == nil {
		return nil, 0, nil
	}
	var only map[uint64]struct{}
	var count uint64
	sources := 0
	add := func(change *txChanges) {
		if change == nil {
			return
		}
		upserts := change.upsertEdges
		if nodes {
			upserts = change.upsertNodes
		}
		if len(upserts) == 0 {
			return
		}
		if only == nil {
			only = upserts
		}
		sources++
		count = saturatingAdd(count, uint64(len(upserts)))
	}
	for _, stage := range tx.changes.orderedChildStages {
		add(stage.changes)
	}
	add(tx.changes.queryIndexOverlay)
	add(tx.changes)
	if only == nil {
		return nil, 0, nil
	}
	if sources == 1 {
		return only, 0, nil
	}
	bytes := saturatingMul(count, 16)
	if budget != nil {
		if err := budget.chargeTemporary(bytes); err != nil {
			return nil, 0, err
		}
	}
	upserts := make(map[uint64]struct{}, count)
	copyUpserts := func(change *txChanges) {
		if change == nil {
			return
		}
		values := change.upsertEdges
		if nodes {
			values = change.upsertNodes
		}
		maps.Copy(upserts, values)
	}
	for _, stage := range tx.changes.orderedChildStages {
		copyUpserts(stage.changes)
	}
	copyUpserts(tx.changes.queryIndexOverlay)
	copyUpserts(tx.changes)
	return upserts, bytes, nil
}

func (plan *queryPlan) indexedNodeIDs(tx *Tx, pattern nodePattern, params map[string]any, limit uint, budget *queryBudget) ([]uint64, bool, error) {
	if tx.queryIndexesDisabled {
		return nil, false, nil
	}
	if pattern.Var == "" || len(pattern.Labels) == 0 {
		return nil, false, nil
	}
	type candidate struct {
		definition     store.PropertyIndexDefinition
		value          any
		alternate      any
		valueCount     int
		alternateCount int
		count          int
	}
	var best *candidate
	indexedCount := 0
	var postingBytes uint64
	defer func() { budget.releaseTemporary(postingBytes) }()
	for _, clause := range plan.whereClauses {
		if clause.Kind != whereEquals || clause.Var != pattern.Var {
			continue
		}
		switch clause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		value, err := clause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return nil, false, err
		}
		if hasNestedNumericValue(value) {
			continue
		}
		for _, label := range pattern.Labels {
			definition := store.PropertyIndexDefinition{Scope: label, Property: clause.Property}
			if !tx.graph.NodeProperties.Has(definition) {
				continue
			}
			count, found, err := tx.graph.NodeProperties.CardinalityContext(queryScanContext(budget), definition, value, queryScanCharge(budget))
			if err != nil {
				return nil, false, err
			}
			if !found {
				break
			}
			indexedCount++
			valueCount := count
			alternateCount := 0
			var alternate any
			if other, ok := alternateNumericIndexValue(value); ok {
				alternate = other
				more, found, err := tx.graph.NodeProperties.CardinalityContext(queryScanContext(budget), definition, other, queryScanCharge(budget))
				if err != nil {
					return nil, false, err
				}
				if found {
					alternateCount = more
					count += more
				}
			}
			if best == nil || count < best.count {
				best = &candidate{definition: definition, value: value, alternate: alternate, valueCount: valueCount, alternateCount: alternateCount, count: count}
			}
			break
		}
	}
	if best == nil {
		return nil, false, nil
	}
	upserts, overlayBytes, err := tx.queryIndexUpserts(true, budget)
	if err != nil {
		return nil, false, err
	}
	defer budget.releaseTemporary(overlayBytes)
	if indexedCount == 1 && limit != ^uint(0) && len(plan.whereClauses) > 1 {
		ids, err := plan.boundedFilteredNodeIDs(tx, pattern, best.definition, best.value, best.valueCount+best.alternateCount, params, limit, upserts, budget)
		return ids, true, err
	}
	lookupLimit := ^uint(0)
	if len(plan.whereClauses) == 1 {
		lookupLimit = limit
	}
	ids, bytes, err := indexedNodePosting(tx, best.definition, best.value, best.valueCount, lookupLimit, upserts, budget)
	if err != nil {
		return nil, false, err
	}
	postingBytes = saturatingAdd(postingBytes, bytes)
	if best.alternate != nil {
		more, bytes, err := indexedNodePosting(tx, best.definition, best.alternate, best.alternateCount, lookupLimit, upserts, budget)
		if err != nil {
			return nil, false, err
		}
		postingBytes = saturatingAdd(postingBytes, bytes)
		combinedBytes := uint64(len(ids)+len(more)) * 8
		if err := budget.chargeTemporary(combinedBytes); err != nil {
			return nil, false, err
		}
		postingBytes = saturatingAdd(postingBytes, combinedBytes)
		combined := make([]uint64, len(ids)+len(more))
		copy(combined, ids)
		copy(combined[len(ids):], more)
		ids = combined
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if limit != ^uint(0) && len(plan.whereClauses) == 1 && uint(len(ids)) > limit {
		ids = ids[:limit]
	}
	return ids, true, nil
}

func (plan *queryPlan) indexedNodeLookupLimit(pattern nodePattern, limit, skip int) uint {
	if plan.limitExpr == nil || limit == 0 || skip != 0 || len(plan.orderClauses) != 0 || len(pattern.Labels) != 1 || len(pattern.Properties) != 0 || len(pattern.PropertyExprs) != 0 || plan.wherePredicate != nil || plan.returnClause == nil || plan.returnClause.CountAlias != "" || plan.returnClause.hasAggregates() || plan.returnClause.Distinct || len(plan.matchPatterns) != 1 || plan.mutates() {
		return ^uint(0)
	}
	for _, clause := range plan.whereClauses {
		if clause.Var != pattern.Var {
			return ^uint(0)
		}
		switch clause.Kind {
		case whereEquals, whereBindingID:
			switch clause.Expr.(type) {
			case literalExpr, paramExpr:
			default:
				return ^uint(0)
			}
		case whereIsNull, whereIsNotNull:
		default:
			return ^uint(0)
		}
	}
	return uint(limit)
}

func (plan *queryPlan) boundedFilteredNodeIDs(tx *Tx, pattern nodePattern, definition store.PropertyIndexDefinition, value any, postingCount int, params map[string]any, limit uint, upserts map[uint64]struct{}, budget *queryBudget) ([]uint64, error) {
	normalized, normalizedBytes, err := normalizeMutationValue(value, budget)
	if err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(normalizedBytes)
	expectedBytes := uint64(len(plan.whereClauses)) * 16
	if err := budget.chargeTemporary(expectedBytes); err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(expectedBytes)
	expected := make([]any, len(plan.whereClauses))
	for i, clause := range plan.whereClauses {
		if clause.Var != pattern.Var {
			continue
		}
		if clause.Kind == whereEquals || clause.Kind == whereBindingID {
			expected[i], err = clause.Expr.eval(queryRow{}, params, nil)
			if err != nil {
				return nil, err
			}
		}
	}
	resultCap := postingCount
	resultCap += len(upserts)
	if limit != ^uint(0) && uint(resultCap) > limit {
		resultCap = int(limit)
	}
	resultBytes := uint64(resultCap) * 8
	if err := budget.chargeTemporary(resultBytes); err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(resultBytes)
	results := make([]uint64, 0, resultCap)
	visit := func(indexValue any) error {
		_, err := tx.graph.NodeProperties.VisitContext(queryScanContext(budget), definition, indexValue, queryScanCharge(budget), func(id uint64) error {
			scope := budget.sourceScope()
			defer scope.close()
			if err := budget.check(0, len(results)); err != nil {
				return err
			}
			if _, changed := upserts[id]; changed {
				return nil
			}
			node, readErr := budget.readNode(tx.graph, id)
			if readErr != nil {
				return readErr
			}
			matches, matchErr := plan.nodeMatchesBoundedFilter(node, pattern, expected, budget)
			if matchErr != nil {
				return matchErr
			}
			indexMatches, indexErr := nodeMatchesIndexedProperty(node, definition, indexValue, budget)
			if indexErr != nil {
				return indexErr
			}
			if indexMatches && matches {
				results = insertPropertyIndexID(results, id, limit)
			}
			return nil
		})
		return err
	}
	if err := visit(normalized); err != nil {
		return nil, err
	}
	if alternate, ok := alternateNumericIndexValue(normalized); ok {
		if err := visit(alternate); err != nil {
			return nil, err
		}
	}
	if upserts != nil {
		for id := range upserts {
			if err := budget.check(1, len(results)); err != nil {
				return nil, err
			}
			node, err := budget.readNode(tx.graph, id)
			if err != nil {
				return nil, err
			}
			matches, matchErr := plan.nodeMatchesBoundedFilter(node, pattern, expected, budget)
			if matchErr != nil {
				return nil, matchErr
			}
			indexMatches, indexErr := nodeMatchesIndexedProperty(node, definition, normalized, budget)
			if indexErr != nil {
				return nil, indexErr
			}
			if indexMatches && matches {
				results = insertPropertyIndexID(results, id, limit)
			}
		}
	}
	return results, nil
}

func (plan *queryPlan) nodeMatchesBoundedFilter(node *store.NodeRecord, pattern nodePattern, expected []any, budget *queryBudget) (bool, error) {
	if node == nil || !store.LabelsMatch(node, pattern.Labels) {
		return false, nil
	}
	matches, err := queryPropertiesMatchWithBudget(node.Properties, pattern.Properties, budget)
	if err != nil || !matches {
		return matches, err
	}
	binding := boundValue{Node: node}
	for i, clause := range plan.whereClauses {
		if clause.Var != pattern.Var {
			continue
		}
		value, exists := propertyFromBinding(binding, clause.Property)
		switch clause.Kind {
		case whereEquals:
			match, err := queryValuesEqualWithBudget(value, expected[i], budget)
			if err != nil || !exists || !match {
				return false, err
			}
		case whereIsNull:
			if exists && value != nil {
				return false, nil
			}
		case whereIsNotNull:
			if !exists || value == nil {
				return false, nil
			}
		case whereBindingID:
			expectedID, ok := normalizeInt64(expected[i])
			if !ok || expectedID != int64(node.ID) {
				return false, nil
			}
		default:
			return false, nil
		}
	}
	return true, nil
}

func (plan *queryPlan) indexedEdgeIDs(tx *Tx, pattern edgePattern, params map[string]any, budget *queryBudget) ([]uint64, bool, error) {
	if tx.queryIndexesDisabled {
		return nil, false, nil
	}
	if pattern.EdgeVar == "" || pattern.EdgeType == "" {
		return nil, false, nil
	}
	type candidate struct {
		definition     store.PropertyIndexDefinition
		value          any
		alternate      any
		valueCount     int
		alternateCount int
		count          int
	}
	var best *candidate
	var postingBytes uint64
	defer func() { budget.releaseTemporary(postingBytes) }()
	for _, clause := range plan.whereClauses {
		if clause.Kind != whereEquals || clause.Var != pattern.EdgeVar {
			continue
		}
		switch clause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		value, err := clause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return nil, false, err
		}
		if hasNestedNumericValue(value) {
			continue
		}
		definition := store.PropertyIndexDefinition{Scope: pattern.EdgeType, Property: clause.Property}
		if !tx.graph.EdgeProperties.Has(definition) {
			continue
		}
		count, found, err := tx.graph.EdgeProperties.CardinalityContext(queryScanContext(budget), definition, value, queryScanCharge(budget))
		if err != nil {
			return nil, false, err
		}
		if !found {
			continue
		}
		valueCount := count
		alternateCount := 0
		var alternate any
		if other, ok := alternateNumericIndexValue(value); ok {
			alternate = other
			more, found, err := tx.graph.EdgeProperties.CardinalityContext(queryScanContext(budget), definition, other, queryScanCharge(budget))
			if err != nil {
				return nil, false, err
			}
			if found {
				alternateCount = more
				count += more
			}
		}
		if best == nil || count < best.count {
			best = &candidate{definition: definition, value: value, alternate: alternate, valueCount: valueCount, alternateCount: alternateCount, count: count}
		}
	}
	if best == nil {
		return nil, false, nil
	}
	upserts, overlayBytes, err := tx.queryIndexUpserts(false, budget)
	if err != nil {
		return nil, false, err
	}
	defer budget.releaseTemporary(overlayBytes)
	ids, bytes, err := indexedEdgePosting(tx, best.definition, best.value, best.valueCount, ^uint(0), upserts, budget)
	if err != nil {
		return nil, false, err
	}
	postingBytes = saturatingAdd(postingBytes, bytes)
	if best.alternate != nil {
		more, bytes, err := indexedEdgePosting(tx, best.definition, best.alternate, best.alternateCount, ^uint(0), upserts, budget)
		if err != nil {
			return nil, false, err
		}
		postingBytes = saturatingAdd(postingBytes, bytes)
		combinedBytes := uint64(len(ids)+len(more)) * 8
		if err := budget.chargeTemporary(combinedBytes); err != nil {
			return nil, false, err
		}
		postingBytes = saturatingAdd(postingBytes, combinedBytes)
		combined := make([]uint64, len(ids)+len(more))
		copy(combined, ids)
		copy(combined[len(ids):], more)
		ids = combined
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	return ids, true, nil
}

func indexedNodePosting(tx *Tx, definition store.PropertyIndexDefinition, value any, count int, limit uint, upserts map[uint64]struct{}, budget *queryBudget) ([]uint64, uint64, error) {
	count += len(upserts)
	if limit != ^uint(0) && uint(count) > limit {
		count = int(limit)
	}
	bytes := uint64(count) * 8
	if err := budget.chargeTemporary(bytes); err != nil {
		return nil, 0, err
	}
	ids := make([]uint64, 0, count)
	_, err := tx.graph.NodeProperties.VisitContext(queryScanContext(budget), definition, value, queryScanCharge(budget), func(id uint64) error {
		scope := budget.sourceScope()
		defer scope.close()
		if err := budget.check(0, len(ids)); err != nil {
			return err
		}
		if _, changed := upserts[id]; changed {
			return nil
		}
		node, readErr := budget.readNode(tx.graph, id)
		if readErr != nil {
			return readErr
		}
		matches, matchErr := nodeMatchesIndexedProperty(node, definition, value, budget)
		if matchErr != nil {
			return matchErr
		}
		if matches {
			ids = appendIndexedPostingID(ids, id, limit)
		}
		return nil
	})
	if err != nil {
		budget.releaseTemporary(bytes)
		return nil, 0, err
	}
	if upserts != nil {
		for id := range upserts {
			if err := budget.check(1, len(ids)); err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			node, err := budget.readNode(tx.graph, id)
			if err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			matches, err := nodeMatchesIndexedProperty(node, definition, value, budget)
			if err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			if matches {
				ids = appendIndexedPostingID(ids, id, limit)
			}
		}
	}
	return ids, bytes, nil
}

func indexedEdgePosting(tx *Tx, definition store.PropertyIndexDefinition, value any, count int, limit uint, upserts map[uint64]struct{}, budget *queryBudget) ([]uint64, uint64, error) {
	count += len(upserts)
	if limit != ^uint(0) && uint(count) > limit {
		count = int(limit)
	}
	bytes := uint64(count) * 8
	if err := budget.chargeTemporary(bytes); err != nil {
		return nil, 0, err
	}
	ids := make([]uint64, 0, count)
	_, err := tx.graph.EdgeProperties.VisitContext(queryScanContext(budget), definition, value, queryScanCharge(budget), func(id uint64) error {
		scope := budget.sourceScope()
		defer scope.close()
		if err := budget.check(0, len(ids)); err != nil {
			return err
		}
		if _, changed := upserts[id]; changed {
			return nil
		}
		edge, readErr := budget.readEdge(tx.graph, id)
		if readErr != nil {
			return readErr
		}
		matches, matchErr := edgeMatchesIndexedProperty(edge, definition, value, budget)
		if matchErr != nil {
			return matchErr
		}
		if matches {
			ids = appendIndexedPostingID(ids, id, limit)
		}
		return nil
	})
	if err != nil {
		budget.releaseTemporary(bytes)
		return nil, 0, err
	}
	if upserts != nil {
		for id := range upserts {
			if err := budget.check(1, len(ids)); err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			edge, err := budget.readEdge(tx.graph, id)
			if err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			matches, err := edgeMatchesIndexedProperty(edge, definition, value, budget)
			if err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
			if matches {
				ids = appendIndexedPostingID(ids, id, limit)
			}
		}
	}
	return ids, bytes, nil
}

func nodeMatchesIndexedProperty(node *store.NodeRecord, definition store.PropertyIndexDefinition, value any, budget *queryBudget) (bool, error) {
	if node == nil || !slices.Contains(node.Labels, definition.Scope) {
		return false, nil
	}
	stored, ok := node.Properties.Lookup(definition.Property)
	if !ok {
		return false, nil
	}
	return queryValuesEqualWithBudget(stored, value, budget)
}

func edgeMatchesIndexedProperty(edge *store.EdgeRecord, definition store.PropertyIndexDefinition, value any, budget *queryBudget) (bool, error) {
	if edge == nil || edge.Type != definition.Scope {
		return false, nil
	}
	stored, ok := edge.Properties.Lookup(definition.Property)
	if !ok {
		return false, nil
	}
	return queryValuesEqualWithBudget(stored, value, budget)
}

func appendIndexedPostingID(ids []uint64, id uint64, limit uint) []uint64 {
	if limit == ^uint(0) {
		return append(ids, id)
	}
	return insertPropertyIndexID(ids, id, limit)
}

func intersectSortedIDs(left, right []uint64, budget *queryBudget) ([]uint64, error) {
	result := left[:0]
	visited := 0
	for i, j := 0, 0; i < len(left) && j < len(right); {
		if visited%64 == 0 {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
		}
		visited++
		switch {
		case left[i] < right[j]:
			i++
		case left[i] > right[j]:
			j++
		default:
			result = append(result, left[i])
			i++
			j++
		}
	}
	return result, nil
}

func alternateNumericIndexValue(value any) (any, bool) {
	switch value := value.(type) {
	case int64:
		converted := float64(value)
		return converted, int64(converted) == value
	case float64:
		if value >= -9223372036854775808 && value < 9223372036854775808 && value == math.Trunc(value) {
			return int64(value), true
		}
	}
	return nil, false
}

// hasNestedNumericValue reports composite values whose numeric equality does
// not match the property index's typed composite keys.
func hasNestedNumericValue(value any) bool {
	switch value := value.(type) {
	case []any:
		for _, item := range value {
			if containsNumericValue(item) {
				return true
			}
		}
	case map[string]any:
		for _, item := range value {
			if containsNumericValue(item) {
				return true
			}
		}
	}
	return false
}

func containsNumericValue(value any) bool {
	switch value := value.(type) {
	case int64, float64:
		return true
	case []any, map[string]any:
		return hasNestedNumericValue(value)
	default:
		return false
	}
}

func (plan *queryPlan) bindingNodeID(name string, params map[string]any) (uint64, bool, error) {
	for _, clause := range plan.whereClauses {
		if clause.Kind != whereBindingID || clause.Var != name {
			continue
		}
		switch clause.Expr.(type) {
		case literalExpr, paramExpr:
		default:
			continue
		}
		value, err := clause.Expr.eval(queryRow{}, params, nil)
		if err != nil {
			return 0, false, err
		}
		id, ok := normalizeInt64(value)
		if !ok {
			return 0, false, fmt.Errorf("id comparison requires integer, got %T", value)
		}
		if id < 0 {
			return 0, true, nil
		}
		return uint64(id), true, nil
	}
	return 0, false, nil
}

func (clause *unwindClause) apply(rows []queryRow, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	nextRows := make([]queryRow, 0)
	for _, row := range rows {
		value, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil {
			return nil, err
		}
		list, ok := value.([]any)
		if !ok {
			return nil, fmt.Errorf("UNWIND requires list value, got %T", value)
		}
		for _, item := range list {
			if err := budget.check(1, len(nextRows)+1); err != nil {
				return nil, err
			}
			nextRow := row.clone()
			binding, ok := item.(boundValue)
			if !ok {
				if budget.sourceBytes != 0 {
					if err := budget.chargeTemporary(queryValueBytes(item)); err != nil {
						return nil, err
					}
					item = cloneRetainedQueryValue(item)
				}
				binding = boundValue{Value: item, HasValue: true}
			}
			nextRow.set(clause.Var, binding)
			if budget.source != nil {
				budget.escapeSource(nextRow)
			}
			nextRows = append(nextRows, nextRow)
		}
	}
	return nextRows, nil
}

func (pattern nodePattern) apply(tx *Tx, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	nextRows := make([]queryRow, 0)
	outputRoot := budget.rowSources(nextRows)
	defer outputRoot.close(budget)
	if len(rows) == 0 {
		return nextRows, nil
	}
	visitNode := func(node *store.NodeRecord) error {
		var err error
		nextRows, err = pattern.appendNodeRows(rows, node, nextRows, budget)
		outputRoot.setRows(nextRows)
		return err
	}
	if len(pattern.Labels) == 0 {
		if err := budget.visitNodes(tx.graph, visitNode); err != nil {
			return nil, err
		}
		return nextRows, nil
	}
	anchor := pattern.Labels[0]
	var anchorCount uint64
	var err error
	// A paged EXISTS can stop on its first candidate. Counting the entire
	// posting first would defeat that early exit for a single label.
	if budget.matchRowSink == nil || tx.graph.PageBase == nil || len(pattern.Labels) > 1 {
		anchorCount, err = tx.graph.LabelCountContext(queryScanContext(budget), anchor, queryScanCharge(budget))
		if err != nil {
			return nil, err
		}
	}
	for _, label := range pattern.Labels[1:] {
		count, err := tx.graph.LabelCountContext(queryScanContext(budget), label, queryScanCharge(budget))
		if err != nil {
			return nil, err
		}
		if count < anchorCount {
			anchor, anchorCount = label, count
		}
	}
	// Resident StringPostings intentionally expose unordered iteration. The old
	// query path used Get (which sorts IDs), so restore that stable row order for
	// the in-memory graph. Page-backed label visitors are already ordered and
	// stay callback-streamed here.
	if tx.graph.PageBase == nil {
		candidateBytes := anchorCount * 8
		if err := budget.chargeTemporary(candidateBytes); err != nil {
			return nil, err
		}
		defer budget.releaseTemporary(candidateBytes)
		ids := make([]uint64, 0, int(anchorCount))
		if err := tx.graph.VisitLabel(budget.ctx, anchor, func(id uint64) error {
			ids = append(ids, id)
			return nil
		}); err != nil {
			return nil, err
		}
		slices.Sort(ids)
		for _, id := range ids {
			node, err := budget.readNode(tx.graph, id)
			if err != nil {
				return nil, err
			}
			if node == nil {
				continue
			}
			nextRows, err = pattern.appendNodeRows(rows, node, nextRows, budget)
			outputRoot.setRows(nextRows)
			if err != nil {
				return nil, err
			}
		}
		return nextRows, nil
	}
	err = tx.graph.VisitLabel(budget.ctx, anchor, func(id uint64) error {
		scope := budget.sourceScope()
		defer scope.close()
		node, err := budget.readNode(tx.graph, id)
		if err != nil || node == nil {
			return err
		}
		return visitNode(node)
	})
	if err != nil {
		return nil, err
	}
	return nextRows, nil
}

func (pattern nodePattern) applyID(tx *Tx, rows []queryRow, nodeID uint64, nextRows []queryRow, budget *queryBudget) ([]queryRow, error) {
	outputRoot := budget.rowSources(nextRows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	node, err := budget.readNode(tx.graph, nodeID)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nextRows, nil
	}
	return pattern.appendNodeRows(rows, node, nextRows, budget)
}

func (pattern nodePattern) appendNodeRows(rows []queryRow, node *store.NodeRecord, nextRows []queryRow, budget *queryBudget) ([]queryRow, error) {
	for _, row := range rows {
		if err := budget.check(1, len(nextRows)); err != nil {
			return nil, err
		}
		if !store.LabelsMatch(node, pattern.Labels) {
			continue
		}
		matches, err := queryPropertiesMatchWithBudget(node.Properties, pattern.Properties, budget)
		if err != nil {
			return nil, err
		}
		if !matches {
			continue
		}
		if pattern.Var != "" {
			if existing, ok := row.get(pattern.Var); ok {
				if existing.Node == nil || existing.Node.ID != node.ID {
					continue
				}
				if err := budget.check(0, len(nextRows)+1); err != nil {
					return nil, err
				}
				if budget.matchRowSink != nil {
					if err := budget.matchRowSink(row); err != nil {
						return nil, err
					}
					continue
				}
				nextRows = append(nextRows, row)
				continue
			}
		}
		if err := budget.check(0, len(nextRows)+1); err != nil {
			return nil, err
		}
		nextRow := row.clone()
		if pattern.Var != "" {
			nextRow.set(pattern.Var, boundValue{Node: node})
		}
		if budget.matchRowSink != nil {
			if err := budget.matchRowSink(nextRow); err != nil {
				return nil, err
			}
			continue
		}
		if budget.source != nil {
			budget.escapeSource(nextRow)
		}
		nextRows = append(nextRows, nextRow)
	}
	return nextRows, nil
}

func (pattern edgePattern) apply(tx *Tx, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	for _, row := range rows {
		left, _ := boundNode(row, pattern.Left.Var)
		right, _ := boundNode(row, pattern.Right.Var)
		if left == nil && right == nil {
			return pattern.applyAll(tx, rows, pattern.EdgeType, budget)
		}
	}

	nextRows := make([]queryRow, 0)
	for _, row := range rows {
		left, leftBound := boundNode(row, pattern.Left.Var)
		right, rightBound := boundNode(row, pattern.Right.Var)
		if (leftBound && left == nil) || (rightBound && right == nil) {
			continue
		}
		if left != nil {
			var err error
			nextRows, err = pattern.applyAdjacent(tx, row, left.ID, true, false, nextRows, budget)
			if err != nil {
				return nil, err
			}
			if pattern.Undirected {
				nextRows, err = pattern.applyAdjacent(tx, row, left.ID, false, true, nextRows, budget)
				if err != nil {
					return nil, err
				}
			}
			continue
		}
		if right != nil {
			var err error
			nextRows, err = pattern.applyAdjacent(tx, row, right.ID, false, false, nextRows, budget)
			if err != nil {
				return nil, err
			}
			if pattern.Undirected {
				nextRows, err = pattern.applyAdjacent(tx, row, right.ID, true, true, nextRows, budget)
				if err != nil {
					return nil, err
				}
			}
			continue
		}
		return nil, nil
	}
	return nextRows, nil
}

func boundNode(row queryRow, name string) (*store.NodeRecord, bool) {
	if name == "" {
		return nil, false
	}
	binding, ok := row.get(name)
	if !ok {
		return nil, false
	}
	return binding.Node, true
}

func (pattern edgePattern) applyAdjacent(tx *Tx, row queryRow, nodeID uint64, outgoing, reverse bool, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	if tx.graph.PageBase != nil {
		return pattern.applyAdjacentPaged(tx, row, nodeID, outgoing, reverse, rows, budget)
	}
	adjacency := tx.graph.Incoming.Get(nodeID)
	if outgoing {
		adjacency = tx.graph.Outgoing.Get(nodeID)
	}
	for edgeID := range adjacency.All() {
		var err error
		rows, err = pattern.applyAdjacentEdge(tx, row, edgeID, reverse, rows, budget)
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (pattern edgePattern) applyAdjacentPaged(tx *Tx, row queryRow, nodeID uint64, outgoing, reverse bool, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	outputRoot := budget.rowSources(rows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	visit := func(edgeID uint64) error {
		scope.reset()
		var err error
		rows, err = pattern.applyAdjacentEdgeWithin(tx, row, edgeID, reverse, rows, budget)
		outputRoot.setRows(rows)
		return err
	}
	if outgoing {
		if pattern.EdgeType != "" {
			err := tx.graph.VisitOutgoingTypeHash(queryTypedScanContext(budget), nodeID, pattern.EdgeType, pattern.typedPostingHash(), visit)
			return rows, err
		}
		err := tx.graph.VisitOutgoing(budget.ctx, nodeID, visit)
		return rows, err
	}
	if pattern.EdgeType != "" {
		err := tx.graph.VisitIncomingTypeHash(queryTypedScanContext(budget), nodeID, pattern.EdgeType, pattern.typedPostingHash(), visit)
		return rows, err
	}
	err := tx.graph.VisitIncoming(budget.ctx, nodeID, visit)
	return rows, err
}

// A read transaction's live input row already owns its immutable endpoint.
// Writable transactions must resolve the current overlay after mutations.
func readTraversalEndpoint(tx *Tx, row queryRow, name string, id uint64, budget *queryBudget) (*store.NodeRecord, error) {
	if tx.readOnly {
		if node, _ := boundNode(row, name); node != nil && node.ID == id {
			if err := budget.check(0, 0); err != nil {
				return nil, err
			}
			return node, nil
		}
	}
	return budget.readNode(tx.graph, id)
}

func (pattern edgePattern) applyAdjacentEdge(tx *Tx, row queryRow, edgeID uint64, reverse bool, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	outputRoot := budget.rowSources(rows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	return pattern.applyAdjacentEdgeWithin(tx, row, edgeID, reverse, rows, budget)
}

func (pattern edgePattern) applyAdjacentEdgeWithin(tx *Tx, row queryRow, edgeID uint64, reverse bool, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	if err := budget.check(1, len(rows)); err != nil {
		return nil, err
	}
	edge, err := budget.readEdge(tx.graph, edgeID)
	if err != nil {
		return nil, err
	}
	if edge == nil || (reverse && edge.SourceID == edge.TargetID) || (pattern.EdgeType != "" && edge.Type != pattern.EdgeType) {
		return rows, nil
	}
	matches, err := queryPropertiesMatchWithBudget(edge.Properties, pattern.Properties, budget)
	if err != nil {
		return nil, err
	}
	if !matches {
		return rows, nil
	}
	if pattern.EdgeVar != "" {
		if existing, ok := row.get(pattern.EdgeVar); ok && (existing.Edge == nil || existing.Edge.ID != edge.ID) {
			return rows, nil
		}
	}
	sourceVar, targetVar := pattern.Left.Var, pattern.Right.Var
	if reverse {
		sourceVar, targetVar = targetVar, sourceVar
	}
	left, err := readTraversalEndpoint(tx, row, sourceVar, edge.SourceID, budget)
	if err != nil {
		return nil, err
	}
	right, err := readTraversalEndpoint(tx, row, targetVar, edge.TargetID, budget)
	if err != nil {
		return nil, err
	}
	if reverse {
		left, right = right, left
	}
	if left == nil || right == nil {
		return rows, nil
	}
	return pattern.appendEdgeRow(row, edge, left, right, rows, budget)
}

func (pattern edgePattern) applyAll(tx *Tx, rows []queryRow, edgeType string, budget *queryBudget) ([]queryRow, error) {
	if tx.graph.PageBase == nil {
		return pattern.applyAllMemory(tx, rows, edgeType, budget)
	}
	return pattern.applyAllPaged(tx, rows, edgeType, budget)
}

func (pattern edgePattern) applyAllMemory(tx *Tx, rows []queryRow, edgeType string, budget *queryBudget) ([]queryRow, error) {
	nextRows := make([]queryRow, 0)
	if len(rows) == 0 {
		return nextRows, nil
	}
	count := tx.graph.Edges.Len()
	if edgeType != "" {
		count = tx.graph.EdgeTypes.Len(edgeType)
	}
	candidateBytes := uint64(count) * 8
	if err := budget.chargeTemporary(candidateBytes); err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(candidateBytes)
	var ids []uint64
	if edgeType == "" {
		ids = store.SortedEdgeIDs(tx.graph)
	} else {
		ids = tx.graph.EdgeTypes.Get(edgeType)
	}
	for _, row := range rows {
		for _, id := range ids {
			edge, err := budget.readEdge(tx.graph, id)
			if err != nil {
				return nil, err
			}
			nextRows, err = pattern.applyEdgeRecord(tx, row, edge, nextRows, budget)
			if err != nil {
				return nil, err
			}
		}
	}
	return nextRows, nil
}

func (pattern edgePattern) applyAllPaged(tx *Tx, rows []queryRow, edgeType string, budget *queryBudget) ([]queryRow, error) {
	nextRows := make([]queryRow, 0)
	outputRoot := budget.rowSources(nextRows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	if len(rows) == 0 {
		return nextRows, nil
	}
	for _, row := range rows {
		visit := func(edge *store.EdgeRecord) error {
			var err error
			nextRows, err = pattern.applyEdgeRecordWithin(tx, row, edge, nextRows, budget)
			outputRoot.setRows(nextRows)
			return err
		}
		var err error
		if edgeType == "" {
			err = budget.visitEdges(tx.graph, visit)
		} else {
			err = tx.graph.VisitEdgeType(budget.ctx, edgeType, func(id uint64) error {
				scope.reset()
				edge, err := budget.readEdge(tx.graph, id)
				if err != nil || edge == nil {
					return err
				}
				return visit(edge)
			})
		}
		if err != nil {
			return nil, err
		}
	}
	return nextRows, nil
}

func (pattern edgePattern) applyEdgeRecord(tx *Tx, row queryRow, edge *store.EdgeRecord, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	outputRoot := budget.rowSources(rows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	return pattern.applyEdgeRecordWithin(tx, row, edge, rows, budget)
}

func (pattern edgePattern) applyEdgeRecordWithin(tx *Tx, row queryRow, edge *store.EdgeRecord, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	if edge == nil {
		return rows, nil
	}
	if err := budget.check(1, len(rows)); err != nil {
		return nil, err
	}
	if pattern.EdgeVar != "" {
		if existing, ok := row.get(pattern.EdgeVar); ok && (existing.Edge == nil || existing.Edge.ID != edge.ID) {
			return rows, nil
		}
	}
	if pattern.EdgeType != "" && edge.Type != pattern.EdgeType {
		return rows, nil
	}
	matches, err := queryPropertiesMatchWithBudget(edge.Properties, pattern.Properties, budget)
	if err != nil || !matches {
		return rows, err
	}
	source, err := readTraversalEndpoint(tx, row, pattern.Left.Var, edge.SourceID, budget)
	if err != nil {
		return nil, err
	}
	target, err := readTraversalEndpoint(tx, row, pattern.Right.Var, edge.TargetID, budget)
	if err != nil {
		return nil, err
	}
	if source == nil || target == nil {
		return rows, nil
	}
	rows, err = pattern.appendEdgeRow(row, edge, source, target, rows, budget)
	if err != nil || !pattern.Undirected || source.ID == target.ID {
		return rows, err
	}
	if err := budget.check(1, len(rows)); err != nil {
		return nil, err
	}
	return pattern.appendEdgeRow(row, edge, target, source, rows, budget)
}

func (pattern edgePattern) applyIDs(tx *Tx, rows []queryRow, edgeIDs []uint64, budget *queryBudget) ([]queryRow, error) {
	bytes := uint64(cap(edgeIDs)) * 8
	if err := budget.chargeTemporary(bytes); err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(bytes)
	nextRows := make([]queryRow, 0)
	outputRoot := budget.rowSources(nextRows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	for _, row := range rows {
		for _, edgeID := range edgeIDs {
			scope.reset()
			var err error
			nextRows, err = pattern.applyEdgeIDWithin(tx, row, edgeID, nextRows, budget)
			outputRoot.setRows(nextRows)
			if err != nil {
				return nil, err
			}
		}
	}
	return nextRows, nil
}

func (pattern edgePattern) appendEdgeRow(row queryRow, edge *store.EdgeRecord, left, right *store.NodeRecord, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	if pattern.Left.Var != "" && pattern.Left.Var == pattern.Right.Var && left.ID != right.ID {
		return rows, nil
	}
	if !store.LabelsMatch(left, pattern.Left.Labels) || !store.LabelsMatch(right, pattern.Right.Labels) ||
		!bindingMatchesNode(row, pattern.Left.Var, left) || !bindingMatchesNode(row, pattern.Right.Var, right) {
		return rows, nil
	}
	leftMatches, err := queryPropertiesMatchWithBudget(left.Properties, pattern.Left.Properties, budget)
	if err != nil {
		return nil, err
	}
	rightMatches, err := queryPropertiesMatchWithBudget(right.Properties, pattern.Right.Properties, budget)
	if err != nil {
		return nil, err
	}
	if !leftMatches || !rightMatches {
		return rows, nil
	}
	if err := budget.check(0, len(rows)+1); err != nil {
		return nil, err
	}
	nextRow := row.clone()
	if pattern.Left.Var != "" {
		nextRow.set(pattern.Left.Var, boundValue{Node: left})
	}
	if pattern.Right.Var != "" {
		nextRow.set(pattern.Right.Var, boundValue{Node: right})
	}
	if pattern.EdgeVar != "" {
		nextRow.set(pattern.EdgeVar, boundValue{Edge: edge})
	}
	if budget.matchRowSink != nil {
		return rows, budget.matchRowSink(nextRow)
	}
	if budget.source != nil {
		budget.escapeSource(nextRow)
	}
	return append(rows, nextRow), nil
}

func (clause *whereClause) apply(tx *Tx, rows []queryRow, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	if clause.Kind == whereVector && tx.db != nil && tx.db.enableVector && tx.graph.VectorDimensions == 0 {
		return nil, errors.New("vector comparison requires configured dimensions")
	}
	filtered := rows[:0]
	var queryTerms []string
	var queryTermBytes uint64
	queryTermsReady := false
	_, queryInvariant := clause.Expr.(literalExpr)
	if !queryInvariant {
		_, queryInvariant = clause.Expr.(paramExpr)
	}
	if clause.Kind == whereFTS {
		defer func() {
			if queryTermsReady {
				budget.releaseTemporary(queryTermBytes)
			}
		}()
	}
	for _, row := range rows {
		if clause.Kind != whereVector {
			if err := budget.check(1, len(filtered)); err != nil {
				return nil, err
			}
		}
		if clause.Kind == whereExpression {
			match, err := clause.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if match == predicateTrue {
				filtered = append(filtered, row)
			}
			continue
		}
		binding, ok := row.get(clause.Var)
		if !ok {
			continue
		}
		if clause.Kind != whereVector && clause.Kind != whereFTS {
			match, err := clause.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if match == predicateTrue {
				filtered = append(filtered, row)
			}
			continue
		}
		value, exists := propertyFromBinding(binding, clause.Property)
		switch clause.Kind {
		case whereVector:
			if budget.vectorNamespace != nil && budget.vectorNamespace.Scope != "" {
				if binding.Node == nil || !slices.Contains(binding.Node.Labels, budget.vectorNamespace.Scope) {
					if err := budget.check(1, len(filtered)); err != nil {
						return nil, err
					}
					continue
				}
			}
			if !exists {
				if err := budget.check(1, len(filtered)); err != nil {
					return nil, err
				}
				continue
			}
			vector, ok := value.([]float32)
			if !ok {
				if err := budget.check(1, len(filtered)); err != nil {
					return nil, err
				}
				continue
			}
			beforeExpr := budget.bytes
			expected, err := evalQueryExpr(clause.Expr, row, params, budget)
			if err != nil {
				return nil, err
			}
			queryVector, ok := expected.([]float32)
			if !ok {
				return nil, fmt.Errorf("vector comparison requires []float32, got %T", expected)
			}
			if err := budget.check(uint64(max(1, len(queryVector))), len(filtered)); err != nil {
				return nil, err
			}
			distance, err := search.VectorDistanceContext(budget.ctx, vector, queryVector)
			budget.releaseTemporary(uint64(budget.bytes - beforeExpr))
			if err != nil {
				return nil, err
			}
			row.Order = float64(distance)
			filtered = append(filtered, row)
		case whereFTS:
			var err error
			terms, termBytes := queryTerms, queryTermBytes
			if !queryTermsReady {
				beforeExpr := budget.bytes
				expected, evalErr := evalQueryExpr(clause.Expr, row, params, budget)
				exprBytes := uint64(budget.bytes - beforeExpr)
				if evalErr != nil {
					return nil, evalErr
				}
				queryText, ok := expected.(string)
				if !ok {
					return nil, fmt.Errorf("fts comparison requires string, got %T", expected)
				}
				terms, termBytes, err = tokenizeQueryText(queryText, budget)
				budget.releaseTemporary(exprBytes)
				if err != nil {
					return nil, err
				}
				if queryInvariant {
					queryTerms, queryTermBytes = terms, termBytes
					queryTermsReady = true
				}
			}
			if len(terms) == 0 {
				if !queryTermsReady {
					budget.releaseTemporary(termBytes)
				}
				continue
			}
			var score float32
			if exists {
				if text, ok := value.(string); ok {
					tokens, tokenBytes, err := tokenizeQueryText(text, budget)
					if err != nil {
						return nil, err
					}
					score, err = scoreQueryFTSTokens(tokens, terms, budget)
					budget.releaseTemporary(tokenBytes)
					if err != nil {
						return nil, err
					}
				}
			}
			if !queryTermsReady {
				budget.releaseTemporary(termBytes)
			}
			if score <= 0 {
				continue
			}
			row.Order = -float64(score)
			filtered = append(filtered, row)
		default:
			return nil, fmt.Errorf("unsupported WHERE kind %q", clause.Kind)
		}
	}

	if clause.Kind == whereVector || clause.Kind == whereFTS {
		if err := sortQueryRows(filtered, func(a queryRow, b queryRow) (int, error) {
			if a.Order < b.Order {
				return -1, nil
			}
			if a.Order > b.Order {
				return 1, nil
			}
			return compareRowBindingsWithBudget(a, b, budget)
		}, budget); err != nil {
			return nil, err
		}
	}
	clear(rows[len(filtered):])
	return filtered, nil
}

func tokenizeQueryText(text string, budget *queryBudget) ([]string, uint64, error) {
	if err := budget.check(uint64(len(text)), 0); err != nil {
		return nil, 0, err
	}
	tokens, err := search.TokenizeContextWithLimit(budget.ctx, text, budget.RemainingPageReadBytes())
	if errors.Is(err, search.ErrTokenizationLimit) {
		return nil, 0, fmt.Errorf("%w: query FTS tokenization exceeds memory budget", ErrResourceLimit)
	}
	if err != nil {
		return nil, 0, err
	}
	logicalBytes := saturatingMul(uint64(len(tokens)), 24)
	for _, token := range tokens {
		logicalBytes = saturatingAdd(logicalBytes, uint64(len(token)))
	}
	if err := budget.chargeTemporary(logicalBytes); err != nil {
		return nil, 0, err
	}
	return tokens, logicalBytes, nil
}

func scoreQueryFTSTokens(tokens, terms []string, budget *queryBudget) (float32, error) {
	var score float32
	for _, term := range terms {
		for _, token := range tokens {
			if err := budget.check(1, 0); err != nil {
				return 0, err
			}
			if token == term {
				score++
			}
		}
	}
	return score, nil
}

func isQueryNull(value any) bool {
	if value == nil {
		return true
	}
	if bv, ok := value.(boundValue); ok {
		return bv.Node == nil && bv.Edge == nil && !bv.HasValue
	}
	return false
}

func evalWhereIn(value any, expected any, budget *queryBudget) (predicateTruth, error) {
	items, ok := expected.([]any)
	if !ok {
		return predicateUnknown, fmt.Errorf("IN requires list value, got %T", expected)
	}
	if value == nil || expected == nil {
		return predicateUnknown, nil
	}
	unknown := false
	for _, item := range items {
		if item == nil {
			unknown = true
			continue
		}
		match, err := queryValuesEqualWithBudget(value, item, budget)
		if err != nil {
			return predicateUnknown, err
		}
		if match {
			return predicateTrue, nil
		}
	}
	if unknown {
		return predicateUnknown, nil
	}
	return predicateFalse, nil
}

func evalWhereStringOp(kind whereKind, value any, expected any, budget *queryBudget) (predicateTruth, error) {
	if value == nil || expected == nil {
		return predicateUnknown, nil
	}
	actualText, actualOK := value.(string)
	expectedText, expectedOK := expected.(string)
	if !actualOK || !expectedOK {
		return predicateUnknown, nil
	}
	switch kind {
	case whereStartsWith:
		if len(actualText) < len(expectedText) {
			return predicateFalse, nil
		}
		comparison, err := compareOrderStringWithBudget(actualText[:len(expectedText)], expectedText, budget)
		return predicateBool(comparison == 0), err
	case whereEndsWith:
		if len(actualText) < len(expectedText) {
			return predicateFalse, nil
		}
		comparison, err := compareOrderStringWithBudget(actualText[len(actualText)-len(expectedText):], expectedText, budget)
		return predicateBool(comparison == 0), err
	default:
		found := expectedText == ""
		err := visitQueryStringMatches(actualText, expectedText, budget, func(int) (bool, error) { found = true; return false, nil })
		return predicateBool(found), err
	}
}

func (clause *whereClause) eval(row queryRow, params map[string]any, budget *queryBudget) (predicateTruth, error) {
	initialBytes := budget.bytes
	defer func() { budget.releaseTemporary(uint64(budget.bytes - initialBytes)) }()
	if clause.Kind == whereExpression {
		left, err := evalQueryExpr(clause.LeftExpr, row, params, budget)
		if err != nil {
			return predicateUnknown, err
		}
		operator := clause.Operator
		if operator == "" {
			operator = whereEquals
		}
		switch operator {
		case whereIsNull:
			return predicateBool(isQueryNull(left)), nil
		case whereIsNotNull:
			return predicateBool(!isQueryNull(left)), nil
		}
		right, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil {
			return predicateUnknown, err
		}
		if isQueryNull(left) {
			left = nil
		}
		switch operator {
		case whereIn:
			return evalWhereIn(left, right, budget)
		case whereStartsWith, whereEndsWith, whereContains:
			return evalWhereStringOp(operator, left, right, budget)
		case whereRegex:
			return evalWhereRegex(left, right, budget)
		}
		if left == nil || right == nil {
			return predicateUnknown, nil
		}
		if operator == whereEquals || operator == whereNotEquals {
			equal, err := queryValuesEqualWithBudget(left, right, budget)
			if operator == whereNotEquals {
				equal = !equal
			}
			return predicateBool(equal), err
		}
		comparison, comparable, err := compareQueryValuesWithBudget(left, right, budget)
		if err != nil {
			return predicateUnknown, err
		}
		if !comparable {
			return predicateUnknown, nil
		}
		return predicateBool(comparisonMatches(operator, comparison)), nil
	}
	binding, ok := row.get(clause.Var)
	if !ok {
		return predicateUnknown, nil
	}
	if clause.Kind == whereBindingID {
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil {
			return predicateUnknown, err
		}
		expectedID, ok := normalizeInt64(expected)
		if !ok {
			return predicateUnknown, fmt.Errorf("id comparison requires integer, got %T", expected)
		}
		gotID, ok := bindingID(binding)
		return predicateBool(ok && gotID == expectedID), nil
	}
	value, exists := propertyFromBinding(binding, clause.Property)
	switch clause.Kind {
	case whereIsNull:
		return predicateBool(!exists || value == nil), nil
	case whereIsNotNull:
		return predicateBool(exists && value != nil), nil
	case whereEquals:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists || value == nil || expected == nil {
			return predicateUnknown, err
		}
		match, err := queryValuesEqualWithBudget(value, expected, budget)
		return predicateBool(match), err
	case whereNotEquals:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists || value == nil || expected == nil {
			return predicateUnknown, err
		}
		match, err := queryValuesEqualWithBudget(value, expected, budget)
		return predicateBool(!match), err
	case whereLess, whereLessEqual, whereGreater, whereGreaterEqual:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists {
			return predicateUnknown, err
		}
		comparison, comparable, err := compareQueryValuesWithBudget(value, expected, budget)
		if err != nil {
			return predicateUnknown, err
		}
		if !comparable {
			return predicateUnknown, nil
		}
		return predicateBool(comparisonMatches(clause.Kind, comparison)), nil
	case whereIn:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists || value == nil || expected == nil {
			return predicateUnknown, err
		}
		return evalWhereIn(value, expected, budget)
	case whereStartsWith, whereEndsWith, whereContains:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists {
			return predicateUnknown, err
		}
		return evalWhereStringOp(clause.Kind, value, expected, budget)
	case whereRegex:
		expected, err := evalQueryExpr(clause.Expr, row, params, budget)
		if err != nil || !exists {
			return predicateUnknown, err
		}
		return evalWhereRegex(value, expected, budget)
	default:
		return predicateUnknown, fmt.Errorf("unsupported boolean WHERE kind %q", clause.Kind)
	}
}

func (predicate booleanPredicate) eval(row queryRow, params map[string]any, budget *queryBudget) (predicateTruth, error) {
	unknown := false
	for _, item := range predicate.Items {
		match, err := item.eval(row, params, budget)
		if err != nil {
			return predicateUnknown, err
		}
		if match == predicateUnknown {
			unknown = true
		}
		if predicate.Operator == "OR" && match == predicateTrue {
			return predicateTrue, nil
		}
		if predicate.Operator == "AND" && match == predicateFalse {
			return predicateFalse, nil
		}
	}
	if unknown {
		return predicateUnknown, nil
	}
	return predicateBool(predicate.Operator == "AND"), nil
}

func (predicate notPredicate) eval(row queryRow, params map[string]any, budget *queryBudget) (predicateTruth, error) {
	match, err := predicate.Item.eval(row, params, budget)
	if err != nil || match == predicateUnknown {
		return predicateUnknown, err
	}
	return predicateBool(match == predicateFalse), nil
}

func predicateBool(value bool) predicateTruth {
	if value {
		return predicateTrue
	}
	return predicateFalse
}

func compareQueryValuesWithBudget(left, right any, budget *queryBudget) (int, bool, error) {
	if text, ok := left.(string); ok {
		if other, ok := right.(string); ok {
			comparison, err := compareOrderStringWithBudget(text, other, budget)
			return comparison, true, err
		}
	}
	comparison, comparable := compareQueryValues(left, right)
	return comparison, comparable, nil
}

func compareQueryValues(left, right any) (int, bool) {
	if left == nil || right == nil {
		return 0, false
	}
	if leftInt, ok := normalizeInt64(left); ok {
		if rightInt, ok := normalizeInt64(right); ok {
			return cmp.Compare(leftInt, rightInt), true
		}
		if rightFloat, ok := right.(float64); ok {
			return compareIntegerFloat(leftInt, rightFloat)
		}
	}
	if leftFloat, ok := left.(float64); ok {
		if rightInt, ok := normalizeInt64(right); ok {
			comparison, comparable := compareIntegerFloat(rightInt, leftFloat)
			return -comparison, comparable
		}
		if rightFloat, ok := right.(float64); ok {
			return cmp.Compare(leftFloat, rightFloat), true
		}
	}
	if leftString, ok := left.(string); ok {
		rightString, ok := right.(string)
		if ok {
			return strings.Compare(leftString, rightString), true
		}
	}
	return 0, false
}

func compareIntegerFloat(integer int64, floating float64) (int, bool) {
	if math.IsNaN(floating) {
		return 0, false
	}
	if floating >= 9223372036854775808 {
		return -1, true
	}
	if floating < -9223372036854775808 {
		return 1, true
	}
	if comparison := cmp.Compare(integer, int64(floating)); comparison != 0 {
		return comparison, true
	}
	return cmp.Compare(float64(integer), floating), true
}

func comparisonMatches(kind whereKind, comparison int) bool {
	switch kind {
	case whereNotEquals:
		return comparison != 0
	case whereLess:
		return comparison < 0
	case whereLessEqual:
		return comparison <= 0
	case whereGreater:
		return comparison > 0
	case whereGreaterEqual:
		return comparison >= 0
	default:
		return false
	}
}

func queryValuesEqual(left any, right any) bool {
	if left == nil || right == nil {
		return false
	}
	leftInt, leftIsInt := left.(int64)
	rightInt, rightIsInt := right.(int64)
	if leftIsInt && rightIsInt {
		return leftInt == rightInt
	}
	leftFloat, leftIsFloat := left.(float64)
	rightFloat, rightIsFloat := right.(float64)
	switch {
	case leftIsFloat && rightIsFloat:
		return leftFloat == rightFloat
	case leftIsInt && rightIsFloat:
		return integerEqualsFloat(leftInt, rightFloat)
	case leftIsFloat && rightIsInt:
		return integerEqualsFloat(rightInt, leftFloat)
	}
	if leftList, ok := left.([]any); ok {
		rightList, ok := right.([]any)
		if !ok || len(leftList) != len(rightList) {
			return false
		}
		for index := range leftList {
			if !queryValuesEqual(leftList[index], rightList[index]) {
				return false
			}
		}
		return true
	}
	if leftMap, ok := left.(map[string]any); ok {
		rightMap, ok := right.(map[string]any)
		return ok && len(leftMap) == len(rightMap) && queryPropertiesMatch(leftMap, rightMap)
	}
	return reflect.DeepEqual(left, right)
}

func queryValuesEqualWithBudget(left, right any, budget *queryBudget) (bool, error) {
	return valuesEqualWithBudget(left, right, budget, false)
}

func valuesEqualWithBudget(left, right any, budget *queryBudget, nullsEqual bool) (bool, error) {
	if err := budget.check(1, 0); err != nil {
		return false, err
	}
	if left == nil || right == nil {
		return nullsEqual && left == nil && right == nil, nil
	}
	leftInt, leftIsInt := left.(int64)
	rightInt, rightIsInt := right.(int64)
	if leftIsInt && rightIsInt {
		return leftInt == rightInt, nil
	}
	leftFloat, leftIsFloat := left.(float64)
	rightFloat, rightIsFloat := right.(float64)
	switch {
	case leftIsFloat && rightIsFloat:
		return leftFloat == rightFloat, nil
	case leftIsInt && rightIsFloat:
		return integerEqualsFloat(leftInt, rightFloat), nil
	case leftIsFloat && rightIsInt:
		return integerEqualsFloat(rightInt, leftFloat), nil
	}
	if leftList, ok := left.([]any); ok {
		rightList, ok := right.([]any)
		if !ok || len(leftList) != len(rightList) {
			return false, nil
		}
		for index := range leftList {
			match, err := valuesEqualWithBudget(leftList[index], rightList[index], budget, nullsEqual)
			if err != nil || !match {
				return match, err
			}
		}
		return true, nil
	}
	if leftMap, ok := left.(map[string]any); ok {
		rightMap, ok := right.(map[string]any)
		if !ok || len(leftMap) != len(rightMap) {
			return false, nil
		}
		for key, leftValue := range leftMap {
			rightValue, ok := rightMap[key]
			if !ok {
				return false, nil
			}
			match, err := valuesEqualWithBudget(leftValue, rightValue, budget, nullsEqual)
			if err != nil || !match {
				return match, err
			}
		}
		return true, nil
	}
	if leftBytes, ok := left.([]byte); ok {
		rightBytes, ok := right.([]byte)
		if !ok || len(leftBytes) != len(rightBytes) || (leftBytes == nil) != (rightBytes == nil) {
			return false, nil
		}
		for start := 0; start < len(leftBytes); start += 4096 {
			end := min(start+4096, len(leftBytes))
			if err := budget.check(uint64((end-start+63)/64), 0); err != nil {
				return false, err
			}
			if !bytes.Equal(leftBytes[start:end], rightBytes[start:end]) {
				return false, nil
			}
		}
		return true, nil
	}
	if leftVector, ok := left.([]float32); ok {
		rightVector, ok := right.([]float32)
		if !ok || len(leftVector) != len(rightVector) || (leftVector == nil) != (rightVector == nil) {
			return false, nil
		}
		for index := range leftVector {
			if index%64 == 0 {
				if err := budget.check(1, 0); err != nil {
					return false, err
				}
			}
			if leftVector[index] != rightVector[index] {
				return false, nil
			}
		}
		return true, nil
	}
	if leftText, ok := left.(string); ok {
		rightText, ok := right.(string)
		if !ok || len(leftText) != len(rightText) {
			return false, nil
		}
		for start := 0; start < len(leftText); start += 4096 {
			end := min(start+4096, len(leftText))
			if err := budget.check(uint64((end-start+63)/64), 0); err != nil {
				return false, err
			}
			if leftText[start:end] != rightText[start:end] {
				return false, nil
			}
		}
		return true, nil
	}
	return reflect.DeepEqual(left, right), nil
}

func queryPropertiesMatch(properties, required map[string]any) bool {
	for key, expected := range required {
		actual, ok := properties[key]
		if !ok || !queryValuesEqual(actual, expected) {
			return false
		}
	}
	return true
}

func queryPropertiesMatchWithBudget(properties store.Properties, required map[string]any, budget *queryBudget) (bool, error) {
	for key, expected := range required {
		actual, ok := properties.Lookup(key)
		if !ok {
			return false, nil
		}
		match, err := queryValuesEqualWithBudget(actual, expected, budget)
		if err != nil || !match {
			return match, err
		}
	}
	return true, nil
}

func integerEqualsFloat(integer int64, floating float64) bool {
	return floating >= -9223372036854775808 && floating < 9223372036854775808 && floating == math.Trunc(floating) && int64(floating) == integer
}

func (clause *setClause) apply(tx *Tx, rows []queryRow, params map[string]any, budget *queryBudget) error {
	var temporaryBytes uint64
	defer func() { budget.releaseTemporary(temporaryBytes) }()
	for index := range rows {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		row := rows[index]
		if err := refreshRowBindings(tx, &row, budget); err != nil {
			return err
		}
		binding, ok := row.get(clause.Var)
		if !ok {
			continue
		}
		var normalized any
		var err error
		if clause.Kind != setLabel {
			value, evalErr := evalQueryExpr(clause.Expr, row, params, budget)
			if evalErr != nil {
				return evalErr
			}
			var temporary uint64
			normalized, temporary, err = normalizeRetainedMutationValue(value, budget)
			if err != nil {
				return err
			}
			temporaryBytes = saturatingAdd(temporaryBytes, temporary)
		}
		switch clause.Kind {
		case setProperty:
			switch {
			case binding.Node != nil:
				binding.Node, err = tx.writableNode(binding.Node.ID, true)
				if err != nil {
					return err
				}
				if normalized == nil {
					binding.Node.Properties.Delete(clause.Property)
				} else {
					binding.Node.Properties.Set(clause.Property, normalized)
				}
				tx.trackNodeProperty(binding.Node.ID, clause.Property)
			case binding.Edge != nil:
				binding.Edge, err = tx.writableEdge(binding.Edge.ID, true)
				if err != nil {
					return err
				}
				if normalized == nil {
					binding.Edge.Properties.Delete(clause.Property)
				} else {
					binding.Edge.Properties.Set(clause.Property, normalized)
				}
				tx.trackEdgeProperty(binding.Edge.ID, clause.Property)
			default:
				return fmt.Errorf("binding %q is neither node nor edge", clause.Var)
			}
		case setReplace:
			props, err := replacementPropertyMap(normalized, budget)
			if err != nil {
				return err
			}
			// Charge the new container while the normalized source map is still live.
			containerBytes := uint64(len(props)) * 64
			if err := budget.chargeTemporary(containerBytes); err != nil {
				return err
			}
			temporaryBytes = saturatingAdd(temporaryBytes, containerBytes)
			compact := store.PropertiesFromMap(props)
			switch {
			case binding.Node != nil:
				binding.Node, err = tx.writableNode(binding.Node.ID, false)
				if err != nil {
					return err
				}
				binding.Node.Properties = compact
			case binding.Edge != nil:
				binding.Edge, err = tx.writableEdge(binding.Edge.ID, false)
				if err != nil {
					return err
				}
				binding.Edge.Properties = compact
			default:
				return fmt.Errorf("binding %q is neither node nor edge", clause.Var)
			}
		case setMerge:
			props, err := mergePropertyMap(normalized)
			if err != nil {
				return err
			}
			switch {
			case binding.Node != nil:
				binding.Node, err = tx.writableNode(binding.Node.ID, true)
				if err != nil {
					return err
				}
				if err := mergeMutationProperties(&binding.Node.Properties, props, budget); err != nil {
					return err
				}
				for key := range props {
					tx.trackNodeProperty(binding.Node.ID, key)
				}
			case binding.Edge != nil:
				binding.Edge, err = tx.writableEdge(binding.Edge.ID, true)
				if err != nil {
					return err
				}
				if err := mergeMutationProperties(&binding.Edge.Properties, props, budget); err != nil {
					return err
				}
				for key := range props {
					tx.trackEdgeProperty(binding.Edge.ID, key)
				}
			default:
				return fmt.Errorf("binding %q is neither node nor edge", clause.Var)
			}
		case setLabel:
			if binding.Node == nil {
				return fmt.Errorf("binding %q is not a node", clause.Var)
			}
			binding.Node, err = tx.writableNode(binding.Node.ID, false)
			if err != nil {
				return err
			}
			if !slices.Contains(binding.Node.Labels, clause.Label) {
				binding.Node.Labels = append(binding.Node.Labels, store.InternString(clause.Label))
				tx.graph.Labels.Add(clause.Label, binding.Node.ID)
			}
		default:
			return fmt.Errorf("unsupported SET kind %q", clause.Kind)
		}
		row.set(clause.Var, binding)
		rows[index] = row
	}
	return nil
}

func refreshRowBindings(tx *Tx, row *queryRow, budget *queryBudget) error {
	root := budget.rowSources([]queryRow{*row})
	defer root.close(budget)
	for slot, binding := range row.slots {
		if !binding.Bound {
			continue
		}
		refreshed, err := refreshQueryEntities(tx, binding, budget)
		if err != nil {
			return err
		}
		row.slots[slot] = refreshed.(boundValue)
	}
	return nil
}

// Retained collections carry references, so mutations refresh nested entities too.
func refreshQueryEntities(tx *Tx, value any, budget *queryBudget) (any, error) {
	if err := budget.check(1, 0); err != nil {
		return nil, err
	}
	switch value := value.(type) {
	case boundValue:
		switch {
		case value.Node != nil:
			current, err := budget.readNode(tx.graph, value.Node.ID)
			if err != nil {
				return nil, err
			}
			if current != nil {
				value.Node = current
				if budget.source != nil {
					budget.escapeSource(value)
				}
			}
		case value.Edge != nil:
			current, err := budget.readEdge(tx.graph, value.Edge.ID)
			if err != nil {
				return nil, err
			}
			if current != nil {
				value.Edge = current
				if budget.source != nil {
					budget.escapeSource(value)
				}
			}
		case value.HasValue:
			var err error
			value.Value, err = refreshQueryEntities(tx, value.Value, budget)
			if err != nil {
				return nil, err
			}
		}
		return value, nil
	case []any:
		for index, item := range value {
			refreshed, err := refreshQueryEntities(tx, item, budget)
			if err != nil {
				return nil, err
			}
			value[index] = refreshed
		}
		return value, nil
	case map[string]any:
		for key, item := range value {
			refreshed, err := refreshQueryEntities(tx, item, budget)
			if err != nil {
				return nil, err
			}
			value[key] = refreshed
		}
		return value, nil
	default:
		return value, nil
	}
}

func (clause *createNodeClause) apply(tx *Tx, rows []queryRow, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	nextRows := make([]queryRow, 0, len(rows))
	var temporaryBytes uint64
	defer func() { budget.releaseTemporary(temporaryBytes) }()
	for _, row := range rows {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
		props := make(map[string]any, len(clause.Props))
		for key, expr := range clause.Props {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
			value, err := evalQueryExpr(expr, row, params, budget)
			if err != nil {
				return nil, err
			}
			normalized, temporary, err := normalizeRetainedMutationValue(value, budget)
			if err != nil {
				return nil, err
			}
			temporaryBytes = saturatingAdd(temporaryBytes, temporary)
			props[key] = normalized
		}

		node, err := tx.CreateNode(CreateNodeOptions{
			Labels:     slices.Clone(clause.Labels),
			Properties: props,
		})
		if err != nil {
			return nil, err
		}

		nextRow := row.clone()
		if clause.Var != "" {
			record, err := budget.readNode(tx.graph, node.ID)
			if err != nil {
				return nil, err
			}
			nextRow.set(clause.Var, boundValue{Node: record})
		}
		if budget.source != nil {
			budget.escapeSource(nextRow)
		}
		nextRows = append(nextRows, nextRow)
	}
	return nextRows, nil
}

func applyCreatePatterns(tx *Tx, rows []queryRow, params map[string]any, patterns []createPatternClause, budget *queryBudget) error {
	var temporaryBytes uint64
	defer func() { budget.releaseTemporary(temporaryBytes) }()
	for rowIndex := range rows {
		row := &rows[rowIndex]
		for _, pattern := range patterns {
			for _, nodePattern := range pattern.Nodes {
				if err := budget.check(1, 0); err != nil {
					return err
				}
				if existing, ok := row.get(nodePattern.Var); ok {
					if existing.Node == nil || len(nodePattern.Labels) != 0 || len(nodePattern.PropertyExprs) != 0 {
						return fmt.Errorf("CREATE binding %q already exists", nodePattern.Var)
					}
					continue
				}
				props := make(map[string]any, len(nodePattern.PropertyExprs))
				for key, expr := range nodePattern.PropertyExprs {
					if err := budget.check(1, 0); err != nil {
						return err
					}
					value, err := evalQueryExpr(expr, *row, params, budget)
					if err != nil {
						return err
					}
					normalized, bytes, err := normalizeRetainedMutationValue(value, budget)
					if err != nil {
						return err
					}
					temporaryBytes = saturatingAdd(temporaryBytes, bytes)
					props[key] = normalized
				}
				node, err := tx.CreateNode(CreateNodeOptions{Labels: slices.Clone(nodePattern.Labels), Properties: props})
				if err != nil {
					return err
				}
				record, err := budget.readNode(tx.graph, node.ID)
				if err != nil {
					return err
				}
				row.set(nodePattern.Var, boundValue{Node: record})
			}
			for _, edge := range pattern.Edges {
				props := make(map[string]valueExpr, len(edge.Properties)+len(edge.PropertyExprs))
				for key, value := range edge.Properties {
					props[key] = literalExpr{Value: value}
				}
				for key, expr := range edge.PropertyExprs {
					props[key] = expr
				}
				clause := &createClause{SourceVar: edge.Left.Var, TargetVar: edge.Right.Var, EdgeVar: edge.EdgeVar, EdgeType: edge.EdgeType, Props: props}
				if err := clause.apply(tx, []queryRow{*row}, params, budget); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (clause *removeClause) apply(tx *Tx, rows []queryRow, budget *queryBudget) error {
	var temporaryBytes uint64
	defer func() { budget.releaseTemporary(temporaryBytes) }()
	for _, row := range rows {
		for _, item := range clause.Items {
			if err := budget.check(1, 0); err != nil {
				return err
			}
			binding, ok := row.get(item.Var)
			if !ok {
				return fmt.Errorf("unknown binding %q", item.Var)
			}
			switch {
			case item.Property != "":
				switch {
				case binding.Node != nil:
					var err error
					binding.Node, err = tx.writableNode(binding.Node.ID, true)
					if err != nil {
						return err
					}
					binding.Node.Properties.Delete(item.Property)
					tx.trackNodeProperty(binding.Node.ID, item.Property)
				case binding.Edge != nil:
					var err error
					binding.Edge, err = tx.writableEdge(binding.Edge.ID, true)
					if err != nil {
						return err
					}
					binding.Edge.Properties.Delete(item.Property)
					tx.trackEdgeProperty(binding.Edge.ID, item.Property)
				default:
					return fmt.Errorf("binding %q is neither node nor edge", item.Var)
				}
			case item.Label != "":
				if binding.Node == nil {
					return fmt.Errorf("binding %q is not a node", item.Var)
				}
				var err error
				binding.Node, err = tx.writableNode(binding.Node.ID, false)
				if err != nil {
					return err
				}
				if slices.Contains(binding.Node.Labels, item.Label) {
					tx.graph.Labels.Remove(item.Label, binding.Node.ID)
				}
				labels, bytes, err := removeLabel(binding.Node.Labels, item.Label, budget)
				if err != nil {
					return err
				}
				temporaryBytes = saturatingAdd(temporaryBytes, bytes)
				binding.Node.Labels = labels
			default:
				return fmt.Errorf("invalid REMOVE item for binding %q", item.Var)
			}
			row.set(item.Var, binding)
		}
	}
	return nil
}

func (clause *createClause) apply(tx *Tx, rows []queryRow, params map[string]any, budget *queryBudget) error {
	if len(clause.Patterns) != 0 {
		return applyCreatePatterns(tx, rows, params, clause.Patterns, budget)
	}
	var temporaryBytes uint64
	defer func() { budget.releaseTemporary(temporaryBytes) }()
	for _, row := range rows {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		sourceBinding, ok := row.get(clause.SourceVar)
		if !ok || sourceBinding.Node == nil {
			return fmt.Errorf("unknown source binding %q", clause.SourceVar)
		}
		targetBinding, ok := row.get(clause.TargetVar)
		if !ok || targetBinding.Node == nil {
			return fmt.Errorf("unknown target binding %q", clause.TargetVar)
		}

		props := make(map[string]any, len(clause.Props))
		for key, expr := range clause.Props {
			if err := budget.check(1, 0); err != nil {
				return err
			}
			value, err := evalQueryExpr(expr, row, params, budget)
			if err != nil {
				return err
			}
			normalized, temporary, err := normalizeRetainedMutationValue(value, budget)
			if err != nil {
				return err
			}
			temporaryBytes = saturatingAdd(temporaryBytes, temporary)
			props[key] = normalized
		}

		edge, err := tx.CreateEdge(sourceBinding.Node.ID, targetBinding.Node.ID, clause.EdgeType, CreateEdgeOptions{
			Properties: props,
		})
		if err != nil {
			return err
		}
		if clause.EdgeVar != "" {
			record, err := budget.readEdge(tx.graph, edge.ID)
			if err != nil {
				return err
			}
			row.set(clause.EdgeVar, boundValue{Edge: record})
		}
	}
	return nil
}

func (clause *deleteClause) apply(tx *Tx, rows []queryRow, budget *queryBudget) error {
	nodeIDs := map[uint64]struct{}{}
	edgeIDs := map[uint64]struct{}{}

	for _, row := range rows {
		for _, name := range clause.Vars {
			if err := budget.check(1, 0); err != nil {
				return err
			}
			binding, ok := row.get(name)
			if !ok {
				return fmt.Errorf("unknown binding %q", name)
			}
			switch {
			case binding.Edge != nil:
				edgeIDs[binding.Edge.ID] = struct{}{}
			case binding.Node != nil:
				nodeIDs[binding.Node.ID] = struct{}{}
			default:
				return fmt.Errorf("binding %q is neither node nor edge", name)
			}
		}
	}

	if !clause.Detach {
		for nodeID := range nodeIDs {
			checkIncident := func(edgeID uint64) error {
				if err := budget.check(1, 0); err != nil {
					return err
				}
				if _, explicitlyDeleted := edgeIDs[edgeID]; !explicitlyDeleted {
					return fmt.Errorf("delete node %d with incident edges", nodeID)
				}
				return nil
			}
			if err := tx.graph.VisitOutgoing(budget.ctx, nodeID, checkIncident); err != nil {
				return err
			}
			if err := tx.graph.VisitIncoming(budget.ctx, nodeID, checkIncident); err != nil {
				return err
			}
		}
	}

	for edgeID := range edgeIDs {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		if err := tx.deleteEdge(edgeID); err != nil {
			return err
		}
	}
	for nodeID := range nodeIDs {
		if err := tx.deleteNodeWithBudget(nodeID, budget); err != nil {
			return err
		}
	}
	return nil
}

func (clause *returnClause) render(rows []queryRow, params map[string]any, budget *queryBudget) (QueryResult, error) {
	if clause.CountAlias != "" {
		if err := budget.chargeResult(64 + 32); err != nil {
			return QueryResult{}, err
		}
		count := int64(0)
		for _, row := range rows {
			if clause.CountVar == "*" {
				count++
				continue
			}
			binding, ok := row.get(clause.CountVar)
			if !ok {
				return QueryResult{}, fmt.Errorf("unknown binding %q", clause.CountVar)
			}
			if binding.Node != nil || binding.Edge != nil || binding.HasValue && binding.Value != nil {
				count++
			}
		}
		return QueryResult{
			Columns: []string{clause.CountAlias},
			Rows: []map[string]any{
				{clause.CountAlias: count},
			},
		}, nil
	}

	result := QueryResult{Columns: make([]string, 0, len(clause.Projections))}
	for _, projection := range clause.Projections {
		result.Columns = append(result.Columns, projection.Alias)
	}

	for _, row := range rows {
		if err := budget.chargeResult(64 + uint64(len(clause.Projections))*32); err != nil {
			return QueryResult{}, err
		}
		resultRow := make(map[string]any, len(clause.Projections))
		for _, projection := range clause.Projections {
			switch projection.Kind {
			case projectionBindingID:
				binding, ok := row.get(projection.Var)
				if !ok {
					resultRow[projection.Alias] = nil
					continue
				}
				value, ok := bindingID(binding)
				if !ok {
					resultRow[projection.Alias] = nil
					continue
				}
				resultRow[projection.Alias] = value
			case projectionProperty:
				binding, ok := row.get(projection.Var)
				if !ok {
					resultRow[projection.Alias] = nil
					continue
				}
				value, exists := propertyFromBinding(binding, projection.Property)
				if !exists {
					resultRow[projection.Alias] = nil
					continue
				}
				if err := budget.chargeResult(queryValueBytes(value)); err != nil {
					return QueryResult{}, err
				}
				resultRow[projection.Alias] = publicPropertyProjectionValue(binding, value)
			case projectionValue:
				binding, ok := row.get(projection.Var)
				if !ok {
					resultRow[projection.Alias] = nil
					continue
				}
				switch {
				case binding.Node != nil:
					if err := budget.chargeResult(queryStoredPropertyBytes(binding.Node.Properties)); err != nil {
						return QueryResult{}, err
					}
					resultRow[projection.Alias] = publicNode(binding.Node)
				case binding.Edge != nil:
					if err := budget.chargeResult(queryStoredPropertyBytes(binding.Edge.Properties)); err != nil {
						return QueryResult{}, err
					}
					resultRow[projection.Alias] = publicEdge(binding.Edge)
				case binding.HasValue:
					if err := budget.chargeResult(queryValueBytes(binding.Value)); err != nil {
						return QueryResult{}, err
					}
					resultRow[projection.Alias] = publicProjectionValue(binding.Value)
				default:
					resultRow[projection.Alias] = nil
				}
			case projectionExpr:
				value, err := clause.projectionValue(projection, row, params, budget)
				if err != nil {
					return QueryResult{}, err
				}
				resultRow[projection.Alias] = value
			default:
				return QueryResult{}, fmt.Errorf("unsupported projection kind %q", projection.Kind)
			}
		}
		result.Rows = append(result.Rows, resultRow)
	}
	return result, nil
}

func (clause *returnClause) renderIterator(it queryIterator, params map[string]any, budget *queryBudget) (QueryResult, error) {
	defer it.Close()
	result := QueryResult{Columns: make([]string, 0, len(clause.Projections))}
	for _, projection := range clause.Projections {
		result.Columns = append(result.Columns, projection.Alias)
	}
	for {
		row, ok, err := it.Next()
		if err != nil {
			return QueryResult{}, err
		}
		if !ok {
			return result, nil
		}
		resultRow, err := clause.renderRow(row, params, budget)
		budget.releaseRows(1)
		if err != nil {
			return QueryResult{}, err
		}
		result.Rows = append(result.Rows, resultRow)
	}
}

func (clause *returnClause) renderRow(row queryRow, params map[string]any, budget *queryBudget) (map[string]any, error) {
	if err := budget.chargeResult(64 + uint64(len(clause.Projections))*32); err != nil {
		return nil, err
	}
	resultRow := make(map[string]any, len(clause.Projections))
	for _, projection := range clause.Projections {
		binding, bound := row.get(projection.Var)
		switch projection.Kind {
		case projectionBindingID:
			if value, ok := bindingID(binding); bound && ok {
				resultRow[projection.Alias] = value
			} else {
				resultRow[projection.Alias] = nil
			}
		case projectionProperty:
			value, exists := propertyFromBinding(binding, projection.Property)
			if !bound || !exists {
				resultRow[projection.Alias] = nil
				continue
			}
			if err := budget.chargeResult(queryValueBytes(value)); err != nil {
				return nil, err
			}
			resultRow[projection.Alias] = publicPropertyProjectionValue(binding, value)
		case projectionValue:
			switch {
			case !bound:
				resultRow[projection.Alias] = nil
			case binding.Node != nil:
				if err := budget.chargeResult(queryStoredPropertyBytes(binding.Node.Properties)); err != nil {
					return nil, err
				}
				resultRow[projection.Alias] = publicNode(binding.Node)
			case binding.Edge != nil:
				if err := budget.chargeResult(queryStoredPropertyBytes(binding.Edge.Properties)); err != nil {
					return nil, err
				}
				resultRow[projection.Alias] = publicEdge(binding.Edge)
			case binding.HasValue:
				if err := budget.chargeResult(queryValueBytes(binding.Value)); err != nil {
					return nil, err
				}
				resultRow[projection.Alias] = publicProjectionValue(binding.Value)
			default:
				resultRow[projection.Alias] = nil
			}
		case projectionExpr:
			value, err := clause.projectionValue(projection, row, params, budget)
			if err != nil {
				return nil, err
			}
			resultRow[projection.Alias] = value
		default:
			return nil, fmt.Errorf("unsupported projection kind %q", projection.Kind)
		}
	}
	return resultRow, nil
}

// publicPropertyProjectionValue preserves stored-property cloning while
// converting query-map fields into public values.
func publicPropertyProjectionValue(binding boundValue, value any) any {
	if binding.Node != nil || binding.Edge != nil {
		// Stored properties cannot contain entity bindings. Clone mutable values
		// while retaining immutable strings, as in the other entity projections.
		return store.CloneValue(value)
	}
	// Query maps can contain entity bindings and string views into larger inputs.
	return publicProjectionValue(value)
}

// publicProjectionValue converts an evaluated expression result into the public
// value shape used by query result rows, mirroring the bare-binding projection.
func publicProjectionValue(value any) any {
	switch value := value.(type) {
	case string:
		return strings.Clone(value)
	case boundValue:
		switch {
		case value.Node != nil:
			return publicNode(value.Node)
		case value.Edge != nil:
			return publicEdge(value.Edge)
		case value.HasValue:
			return publicProjectionValue(value.Value)
		default:
			return nil
		}
	case pathValue:
		nodes := make([]any, len(value.Nodes))
		for i, n := range value.Nodes {
			nodes[i] = publicProjectionValue(n)
		}
		edges := make([]any, len(value.Edges))
		for i, e := range value.Edges {
			edges[i] = publicProjectionValue(e)
		}
		return map[string]any{
			"nodes":         nodes,
			"relationships": edges,
		}
	case []any:
		result := make([]any, len(value))
		for i, item := range value {
			result[i] = publicProjectionValue(item)
		}
		return result
	case map[string]any:
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[strings.Clone(key)] = publicProjectionValue(item)
		}
		return result
	case Node:
		value.Labels = slices.Clone(value.Labels)
		value.Properties = store.ClonePropertyMap(value.Properties)
		return value
	case Edge:
		value.Properties = store.ClonePropertyMap(value.Properties)
		return value
	default:
		return store.CloneValue(value)
	}
}

// projectionValue evaluates one non-aggregate projection for a single row and
// returns the public value shape used by result rows.
func (clause *returnClause) projectionValue(projection projection, row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	binding, bound := row.get(projection.Var)
	switch projection.Kind {
	case projectionBindingID:
		if value, ok := bindingID(binding); bound && ok {
			return value, nil
		}
		return nil, nil
	case projectionProperty:
		value, exists := propertyFromBinding(binding, projection.Property)
		if !bound || !exists {
			return nil, nil
		}
		if err := budget.chargeResult(queryValueBytes(value)); err != nil {
			return nil, err
		}
		return publicPropertyProjectionValue(binding, value), nil
	case projectionExpr:
		before := budget.bytes
		value, err := evalQueryExpr(projection.Expr, row, params, budget)
		defer budget.releaseTemporary(uint64(budget.bytes - before))
		if err != nil {
			return nil, err
		}
		if err := budget.chargeResult(queryValueBytes(value)); err != nil {
			return nil, err
		}
		public := publicProjectionValue(value)
		return public, nil
	case projectionValue:
		if !bound {
			return nil, nil
		}
		switch {
		case binding.Node != nil:
			if err := budget.chargeResult(queryStoredPropertyBytes(binding.Node.Properties)); err != nil {
				return nil, err
			}
			return publicNode(binding.Node), nil
		case binding.Edge != nil:
			if err := budget.chargeResult(queryStoredPropertyBytes(binding.Edge.Properties)); err != nil {
				return nil, err
			}
			return publicEdge(binding.Edge), nil
		case binding.HasValue:
			if err := budget.chargeResult(queryValueBytes(binding.Value)); err != nil {
				return nil, err
			}
			return publicProjectionValue(binding.Value), nil
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unsupported projection kind %q", projection.Kind)
	}
}

// projectRows materialises a WITH projection into rows for the following part,
// applying the WITH filter, DISTINCT, ORDER BY, SKIP and LIMIT.
func (clause *returnClause) projectRows(rows []queryRow, plan *queryPlan, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	next := plan.next
	if next == nil {
		return nil, errors.New("WITH must be followed by another clause")
	}
	projected, err := clause.withRows(rows, next, params, budget)
	if err != nil {
		return nil, err
	}
	if plan.withWhere != nil {
		filtered := projected[:0]
		for _, row := range projected {
			truth, err := plan.withWhere.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if truth == predicateTrue {
				filtered = append(filtered, row)
			}
		}
		clear(projected[len(filtered):])
		projected = filtered
	}
	if clause.Distinct {
		projected, err = clause.distinctWithRows(projected, budget)
		if err != nil {
			return nil, err
		}
	}
	if len(plan.withOrder) != 0 {
		if err := sortQueryRows(projected, func(left, right queryRow) (int, error) {
			for _, order := range plan.withOrder {
				leftVal, err := order.eval(left, budget)
				if err != nil {
					return 0, err
				}
				rightVal, err := order.eval(right, budget)
				if err != nil {
					return 0, err
				}
				comparison, err := compareOrderValuesWithBudget(leftVal, rightVal, budget)
				if err != nil {
					return 0, err
				}
				if comparison == 0 {
					continue
				}
				if order.Desc {
					return -comparison, nil
				}
				return comparison, nil
			}
			return 0, nil
		}, budget); err != nil {
			return nil, err
		}
	}
	skip, err := paginationValue("SKIP", plan.withSkipExpr, params)
	if err != nil {
		return nil, err
	}
	limit, err := paginationValue("LIMIT", plan.withLimitExpr, params)
	if err != nil {
		return nil, err
	}
	if skip > len(projected) {
		skip = len(projected)
	}
	clear(projected[:skip])
	projected = projected[skip:]
	if plan.withLimitExpr != nil && len(projected) > limit {
		clear(projected[limit:])
		projected = projected[:limit]
	}
	return projected, nil
}

// withRows evaluates the WITH items for every input row, folding aggregates when
// the item list contains any.
func (clause *returnClause) withRows(rows []queryRow, next *queryPlan, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	if !clause.hasAggregates() && clause.CountAlias == "" {
		if err := budget.chargeResult(uint64(len(rows)) * 64); err != nil {
			return nil, err
		}
		projected := make([]queryRow, 0, len(rows))
		for _, row := range rows {
			if err := budget.chargeResult(64 + uint64(len(next.slots))*48); err != nil {
				return nil, err
			}
			nextRow := next.newRow()
			for _, projection := range clause.Projections {
				binding, err := clause.withItemBinding(projection, row, params, budget)
				if err != nil {
					return nil, err
				}
				nextRow.set(projectionSlotName(projection), binding)
			}
			projected = append(projected, nextRow)
		}
		return projected, nil
	}
	return clause.aggregateWithRows(rows, next, params, budget)
}

// withItemBinding evaluates one WITH item while keeping node and edge bindings
// usable by the following part.
func (clause *returnClause) withItemBinding(projection projection, row queryRow, params map[string]any, budget *queryBudget) (boundValue, error) {
	switch projection.Kind {
	case projectionValue:
		binding, ok := row.get(projection.Var)
		if !ok {
			return boundValue{HasValue: true}, nil
		}
		return binding, nil
	case projectionProperty:
		binding, ok := row.get(projection.Var)
		if !ok {
			return boundValue{HasValue: true}, nil
		}
		value, exists := propertyFromBinding(binding, projection.Property)
		if !exists {
			return boundValue{HasValue: true}, nil
		}
		if err := budget.chargeResult(queryValueBytes(value)); err != nil {
			return boundValue{}, err
		}
		return boundValue{Value: cloneRetainedQueryValue(value), HasValue: true}, nil
	case projectionBindingID:
		binding, ok := row.get(projection.Var)
		if !ok {
			return boundValue{HasValue: true}, nil
		}
		value, ok := bindingID(binding)
		if !ok {
			return boundValue{HasValue: true}, nil
		}
		return boundValue{Value: value, HasValue: true}, nil
	case projectionExpr:
		before := budget.bytes
		value, err := evalQueryExpr(projection.Expr, row, params, budget)
		defer budget.releaseTemporary(uint64(budget.bytes - before))
		if err != nil {
			return boundValue{}, err
		}
		if binding, ok := value.(boundValue); ok {
			return binding, nil
		}
		if err := budget.chargeResult(queryValueBytes(value)); err != nil {
			return boundValue{}, err
		}
		return boundValue{Value: cloneRetainedQueryValue(value), HasValue: true}, nil
	default:
		return boundValue{}, fmt.Errorf("unsupported WITH item kind %q", projection.Kind)
	}
}

// evalQueryExpr admits expression-owned allocations before materialization.
func evalQueryExpr(expr valueExpr, row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	return expr.eval(row, params, budget)
}
func reserveExpression(budget *queryBudget, bytes uint64) error {
	if budget == nil {
		return nil
	}
	if err := budget.check(0, 0); err != nil {
		return err
	}
	return budget.chargeResult(bytes)
}

// aggregateWithRows groups the input rows by the non-aggregate WITH items.
func (clause *returnClause) aggregateWithRows(rows []queryRow, next *queryPlan, params map[string]any, budget *queryBudget) ([]queryRow, error) {
	if clause.CountAlias != "" {
		count := int64(0)
		for _, row := range rows {
			if clause.CountVar == "*" {
				count++
				continue
			}
			binding, ok := row.get(clause.CountVar)
			if !ok {
				return nil, fmt.Errorf("unknown binding %q", clause.CountVar)
			}
			if binding.Node != nil || binding.Edge != nil || binding.HasValue && binding.Value != nil {
				count++
			}
		}
		if err := budget.chargeResult(64 + uint64(len(next.slots))*48); err != nil {
			return nil, err
		}
		target := next.newRow()
		target.set(clause.countSlotName(), boundValue{Value: count, HasValue: true})
		return []queryRow{target}, nil
	}
	var groupKeys []projection
	for _, projection := range clause.Projections {
		if projection.Kind != projectionAggregate {
			groupKeys = append(groupKeys, projection)
		}
	}
	type withGroup struct {
		values     []boundValue
		aggregates []*aggregateAccumulator
	}
	newGroup := func(values []boundValue) *withGroup {
		group := &withGroup{values: values}
		for _, projection := range clause.Projections {
			if projection.Kind == projectionAggregate {
				group.aggregates = append(group.aggregates, newAggregateAccumulator(projection.Aggregate, projection.Distinct))
			}
		}
		return group
	}
	groups := map[string]*withGroup{}
	var ordered []*withGroup
	defer func() {
		for _, group := range ordered {
			for _, aggregate := range group.aggregates {
				aggregate.releaseDistinct(budget)
			}
		}
	}()
	for _, row := range rows {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
		beforeKeys := budget.bytes
		if err := budget.chargeResult(uint64(len(groupKeys)) * 48); err != nil {
			return nil, err
		}
		values := make([]boundValue, 0, len(groupKeys))
		var keyBuilder strings.Builder
		for _, projection := range groupKeys {
			binding, err := clause.withItemBinding(projection, row, params, budget)
			if err != nil {
				return nil, err
			}
			values = append(values, binding)
			if err := budget.chargeResult(queryValueBytes(binding)); err != nil {
				return nil, err
			}
			public := publicProjectionValue(binding)
			if err := writeDistinctValueKey(&keyBuilder, public, budget); err != nil {
				return nil, err
			}
		}
		key := keyBuilder.String()
		group, ok := groups[key]
		if !ok {
			if err := budget.chargeResult(128 + uint64(len(clause.Projections))*96); err != nil {
				return nil, err
			}
			group = newGroup(values)
			groups[key] = group
			ordered = append(ordered, group)
		} else {
			budget.releaseTemporary(uint64(budget.bytes - beforeKeys))
		}
		aggregateIndex := 0
		for _, projection := range clause.Projections {
			if projection.Kind != projectionAggregate {
				continue
			}
			accumulator := group.aggregates[aggregateIndex]
			aggregateIndex++
			if projection.CountAll {
				if err := accumulator.add(nil, true); err != nil {
					return nil, err
				}
				continue
			}
			if err := accumulator.addExpr(projection.Expr, row, params, budget); err != nil {
				return nil, err
			}
		}
	}
	if len(ordered) == 0 && len(groupKeys) == 0 {
		if err := budget.chargeResult(128 + uint64(len(clause.Projections))*96); err != nil {
			return nil, err
		}
		ordered = append(ordered, newGroup(nil))
	}
	if err := budget.chargeResult(uint64(len(ordered)) * 64); err != nil {
		return nil, err
	}
	projected := make([]queryRow, 0, len(ordered))
	for _, group := range ordered {
		if err := budget.chargeResult(64 + uint64(len(next.slots))*48); err != nil {
			return nil, err
		}
		nextRow := next.newRow()
		keyIndex, aggregateIndex := 0, 0
		for _, projection := range clause.Projections {
			if projection.Kind == projectionAggregate {
				value := group.aggregates[aggregateIndex].result()
				aggregateIndex++
				binding, ok := value.(boundValue)
				if !ok {
					binding = boundValue{Value: value, HasValue: true}
				}
				nextRow.set(projectionSlotName(projection), binding)
				continue
			}
			nextRow.set(projectionSlotName(projection), group.values[keyIndex])
			keyIndex++
		}
		projected = append(projected, nextRow)
	}
	return projected, nil
}

// distinctWithRows drops duplicate projected rows by their item values.
func (clause *returnClause) distinctWithRows(rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	// Keys and public-value clones are scratch. The projected rows retain their
	// original bindings, so none of this workspace survives the clause.
	initialBytes := budget.bytes
	defer func() { budget.releaseTemporary(uint64(budget.bytes - initialBytes)) }()
	seen := map[string]struct{}{}
	out := rows[:0]
	for _, row := range rows {
		rowBytes := budget.bytes
		var keyBuilder strings.Builder
		for _, projection := range clause.Projections {
			binding, ok := row.get(projectionSlotName(projection))
			var value any
			var cloneBytes uint64
			if ok {
				cloneBytes = queryValueBytes(binding)
				if err := budget.chargeTemporary(cloneBytes); err != nil {
					return nil, err
				}
				value = publicProjectionValue(binding)
			}
			err := writeDistinctValueKey(&keyBuilder, value, budget)
			budget.releaseTemporary(cloneBytes)
			if err != nil {
				return nil, err
			}
		}
		key := keyBuilder.String()
		if _, ok := seen[key]; ok {
			budget.releaseTemporary(uint64(budget.bytes - rowBytes))
			continue
		}
		if err := budget.chargeTemporary(16); err != nil {
			return nil, err
		}
		seen[key] = struct{}{}
		out = append(out, row)
	}
	clear(rows[len(out):])
	return out, nil
}

// renderAggregates folds materialized rows into grouped result rows. Rows are
// grouped by the non-aggregate projections; an aggregate-only return produces
// one row even when no input row exists.
func (clause *returnClause) renderAggregates(rows []queryRow, params map[string]any, orders []orderClause, skip, limit int, budget *queryBudget) (QueryResult, error) {
	var groupKeys []projection
	for _, projection := range clause.Projections {
		if projection.Kind != projectionAggregate {
			groupKeys = append(groupKeys, projection)
		}
	}
	type aggregateGroup struct {
		keys       []any
		aggregates []*aggregateAccumulator
	}
	newGroup := func(keys []any) *aggregateGroup {
		group := &aggregateGroup{keys: keys}
		for _, projection := range clause.Projections {
			if projection.Kind == projectionAggregate {
				group.aggregates = append(group.aggregates, newAggregateAccumulator(projection.Aggregate, projection.Distinct))
			}
		}
		return group
	}
	groups := map[string]*aggregateGroup{}
	var ordered []*aggregateGroup
	defer func() {
		for _, group := range ordered {
			for _, aggregate := range group.aggregates {
				aggregate.releaseDistinct(budget)
			}
		}
	}()
	for _, row := range rows {
		if err := budget.check(1, 0); err != nil {
			return QueryResult{}, err
		}
		beforeKeys := budget.bytes
		values := make([]any, 0, len(groupKeys))
		for _, projection := range groupKeys {
			value, err := clause.projectionValue(projection, row, params, budget)
			if err != nil {
				return QueryResult{}, err
			}
			values = append(values, value)
		}
		var keyBuilder strings.Builder
		for _, value := range values {
			if err := writeDistinctValueKey(&keyBuilder, value, budget); err != nil {
				return QueryResult{}, err
			}
		}
		key := keyBuilder.String()
		group, ok := groups[key]
		if !ok {
			if err := budget.chargeResult(128 + uint64(len(clause.Projections))*96); err != nil {
				return QueryResult{}, err
			}
			group = newGroup(values)
			groups[key] = group
			ordered = append(ordered, group)
		} else {
			budget.releaseTemporary(uint64(budget.bytes - beforeKeys))
		}
		aggregateIndex := 0
		for _, projection := range clause.Projections {
			if projection.Kind != projectionAggregate {
				continue
			}
			accumulator := group.aggregates[aggregateIndex]
			aggregateIndex++
			if projection.CountAll {
				if err := accumulator.add(nil, true); err != nil {
					return QueryResult{}, err
				}
				continue
			}
			if err := accumulator.addExpr(projection.Expr, row, params, budget); err != nil {
				return QueryResult{}, err
			}
		}
	}
	if len(ordered) == 0 && len(groupKeys) == 0 {
		if err := budget.chargeResult(128 + uint64(len(clause.Projections))*96); err != nil {
			return QueryResult{}, err
		}
		ordered = append(ordered, newGroup(nil))
	}
	result := QueryResult{Columns: make([]string, 0, len(clause.Projections))}
	for _, projection := range clause.Projections {
		result.Columns = append(result.Columns, projection.Alias)
	}
	rowsOut := make([]map[string]any, 0, len(ordered))
	for _, group := range ordered {
		if err := budget.chargeResult(64 + uint64(len(clause.Projections))*32); err != nil {
			return QueryResult{}, err
		}
		resultRow := make(map[string]any, len(clause.Projections))
		keyIndex, aggregateIndex := 0, 0
		for _, projection := range clause.Projections {
			if projection.Kind == projectionAggregate {
				value := group.aggregates[aggregateIndex].result()
				if err := budget.chargeResult(queryValueBytes(value)); err != nil {
					return QueryResult{}, err
				}
				resultRow[projection.Alias] = publicProjectionValue(value)
				aggregateIndex++
				continue
			}
			resultRow[projection.Alias] = group.keys[keyIndex]
			keyIndex++
		}
		rowsOut = append(rowsOut, resultRow)
	}
	if len(orders) != 0 {
		for _, order := range orders {
			if order.Alias == "" {
				return QueryResult{}, errors.New("ORDER BY expressions must be projected when aggregating")
			}
		}
		if err := sortQueryRows(rowsOut, func(left, right map[string]any) (int, error) {
			for _, order := range orders {
				comparison, err := compareOrderValuesWithBudget(left[order.Alias], right[order.Alias], budget)
				if err != nil {
					return 0, err
				}
				if comparison == 0 {
					continue
				}
				if order.Desc {
					return -comparison, nil
				}
				return comparison, nil
			}
			return 0, nil
		}, budget); err != nil {
			return QueryResult{}, err
		}
	}
	if clause.Distinct {
		distinct, err := distinctResultRows(result.Columns, rowsOut, budget)
		if err != nil {
			return QueryResult{}, err
		}
		rowsOut = distinct
	}
	if skip > len(rowsOut) {
		skip = len(rowsOut)
	}
	rowsOut = rowsOut[skip:]
	if limit >= 0 && len(rowsOut) > limit {
		rowsOut = rowsOut[:limit]
	}
	result.Rows = rowsOut
	return result, nil
}

func queryStoredPropertyBytes(properties store.Properties) uint64 {
	bytes := uint64(properties.Len()) * 32
	for key, value := range properties.All() {
		bytes += uint64(len(key)) + queryValueBytes(value)
	}
	return bytes
}

func queryPropertyBytes(properties map[string]any) uint64 {
	bytes := uint64(len(properties)) * 32
	for key, value := range properties {
		bytes += uint64(len(key)) + queryValueBytes(value)
	}
	return bytes
}

func distinctResultRows(columns []string, rows []map[string]any, budget *queryBudget) ([]map[string]any, error) {
	if err := budget.check(1, 0); err != nil {
		return nil, err
	}
	bytes := uint64(len(rows)) * 64
	if err := budget.chargeTemporary(bytes); err != nil {
		return nil, err
	}
	defer budget.releaseTemporary(bytes)
	var bucketBytes uint64
	defer func() { budget.releaseTemporary(bucketBytes) }()
	distinct := rows[:0]
	buckets := make(map[uint64][]int, len(rows))
	for _, row := range rows {
		if err := budget.check(uint64(len(columns)), len(distinct)); err != nil {
			return nil, err
		}
		key := fnv.New64a()
		for _, column := range columns {
			if err := writeDistinctValueKey(key, row[column], budget); err != nil {
				return nil, err
			}
		}
		encoded := key.Sum64()
		duplicate := false
		for _, index := range buckets[encoded] {
			if err := budget.check(uint64(len(columns)), len(distinct)); err != nil {
				return nil, err
			}
			matches, err := resultRowsEqualWithBudget(columns, row, distinct[index], budget)
			if err != nil {
				return nil, err
			}
			if matches {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		bucket := buckets[encoded]
		if len(bucket) == cap(bucket) {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
			growth := 1
			if cap(bucket) > 0 {
				growth = cap(bucket)
			}
			reserved := uint64(growth) * 8
			if err := budget.chargeTemporary(reserved); err != nil {
				return nil, err
			}
			bucketBytes += reserved
		}
		buckets[encoded] = append(bucket, len(distinct))
		distinct = append(distinct, row)
	}
	return distinct, nil
}

type distinctKeySize uint64

func (size *distinctKeySize) Write(p []byte) (int, error) {
	*size += distinctKeySize(len(p))
	return len(p), nil
}
func (size *distinctKeySize) WriteString(p string) (int, error) {
	*size += distinctKeySize(len(p))
	return len(p), nil
}

func writeDistinctValueKey(writer io.Writer, value any, budget *queryBudget) error {
	if builder, ok := writer.(*strings.Builder); ok {
		var size distinctKeySize
		if err := writeDistinctValueKey(&size, value, budget); err != nil {
			return err
		}
		if err := budget.chargeResult(uint64(size)); err != nil {
			return err
		}
		builder.Grow(int(size))
		// Hide the builder from recursive calls: the complete value is reserved.
		writer = struct{ io.Writer }{builder}
	}

	if err := budget.check(1, 0); err != nil {
		return err
	}
	switch value := value.(type) {
	case nil:
		writeDistinctKeyString(writer, "nil")
	case bool:
		writeDistinctKeyString(writer, "bool")
		if value {
			writeDistinctKeyUint64(writer, 1)
		} else {
			writeDistinctKeyUint64(writer, 0)
		}
	case int64:
		writeDistinctKeyString(writer, "number")
		writeDistinctKeyUint64(writer, uint64(value))
	case float64:
		if value >= -9223372036854775808 && value < 9223372036854775808 && integerEqualsFloat(int64(value), value) {
			writeDistinctKeyString(writer, "number")
			writeDistinctKeyUint64(writer, uint64(int64(value)))
			return nil
		}
		writeDistinctKeyString(writer, "float")
		if value == 0 {
			value = 0
		}
		writeDistinctKeyUint64(writer, math.Float64bits(value))
	case string:
		writeDistinctKeyString(writer, "string")
		if err := writeDistinctKeyValueString(writer, value, budget); err != nil {
			return err
		}
	case []byte:
		if value == nil {
			writeDistinctKeyString(writer, "bytes:nil")
			return nil
		}
		writeDistinctKeyString(writer, "bytes")
		if err := writeDistinctKeyBytes(writer, value, budget); err != nil {
			return err
		}
	case []float32:
		if value == nil {
			writeDistinctKeyString(writer, "vector:nil")
			return nil
		}
		writeDistinctKeyString(writer, "vector")
		writeDistinctKeyUint64(writer, uint64(len(value)))
		for index, item := range value {
			if index%64 == 0 {
				if err := budget.check(1, 0); err != nil {
					return err
				}
			}
			if item == 0 {
				item = 0
			}
			writeDistinctKeyUint64(writer, uint64(math.Float32bits(item)))
		}
	case []any:
		writeDistinctKeyString(writer, "list")
		writeDistinctKeyUint64(writer, uint64(len(value)))
		for _, item := range value {
			if err := writeDistinctValueKey(writer, item, budget); err != nil {
				return err
			}
		}
	case map[string]any:
		bytes := uint64(len(value)) * 32
		if err := budget.chargeTemporary(bytes); err != nil {
			return err
		}
		defer budget.releaseTemporary(bytes)
		keys := make([]string, 0, len(value))
		for key := range value {
			if err := budget.check(1, 0); err != nil {
				return err
			}
			keys = append(keys, key)
		}
		scratch := make([]string, len(keys))
		keys, err := sortDistinctMapKeys(keys, scratch, budget)
		if err != nil {
			return err
		}
		writeDistinctKeyString(writer, "map")
		writeDistinctKeyUint64(writer, uint64(len(keys)))
		for _, key := range keys {
			if err := writeDistinctKeyValueString(writer, key, budget); err != nil {
				return err
			}
			if err := writeDistinctValueKey(writer, value[key], budget); err != nil {
				return err
			}
		}
	case Node:
		writeDistinctKeyString(writer, "node")
		writeDistinctKeyUint64(writer, value.ID)
		writeDistinctKeyUint64(writer, uint64(len(value.Labels)))
		for index, label := range value.Labels {
			if index%64 == 0 {
				if err := budget.check(1, 0); err != nil {
					return err
				}
			}
			if err := writeDistinctKeyValueString(writer, label, budget); err != nil {
				return err
			}
		}
		if err := writeDistinctValueKey(writer, value.Properties, budget); err != nil {
			return err
		}
	case Edge:
		writeDistinctKeyString(writer, "edge")
		writeDistinctKeyUint64(writer, value.ID)
		writeDistinctKeyUint64(writer, value.SourceID)
		writeDistinctKeyUint64(writer, value.TargetID)
		if err := writeDistinctKeyValueString(writer, value.Type, budget); err != nil {
			return err
		}
		if err := writeDistinctValueKey(writer, value.Properties, budget); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported DISTINCT value type %T", value)
	}
	return nil
}

func writeDistinctKeyString(writer io.Writer, value string) {
	writeDistinctKeyUint64(writer, uint64(len(value)))
	_, _ = io.WriteString(writer, value)
}

func writeDistinctKeyValueString(writer io.Writer, value string, budget *queryBudget) error {
	writeDistinctKeyUint64(writer, uint64(len(value)))
	for start := 0; start < len(value); start += 4096 {
		end := min(start+4096, len(value))
		if err := budget.check(uint64((end-start+63)/64), 0); err != nil {
			return err
		}
		_, _ = io.WriteString(writer, value[start:end])
	}
	return nil
}

func writeDistinctKeyBytes(writer io.Writer, value []byte, budget *queryBudget) error {
	writeDistinctKeyUint64(writer, uint64(len(value)))
	for start := 0; start < len(value); start += 4096 {
		end := min(start+4096, len(value))
		if err := budget.check(uint64((end-start+63)/64), 0); err != nil {
			return err
		}
		_, _ = writer.Write(value[start:end])
	}
	return nil
}

func writeDistinctKeyUint64(writer io.Writer, value uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], value)
	_, _ = writer.Write(encoded[:])
}

func sortDistinctMapKeys(keys, scratch []string, budget *queryBudget) ([]string, error) {
	if len(keys) < 2 {
		return keys, nil
	}
	from, to := keys, scratch
	for width := 1; width < len(keys); {
		for start := 0; start < len(keys); start += width * 2 {
			middle := min(start+width, len(keys))
			end := min(start+width*2, len(keys))
			left, right, out := start, middle, start
			for left < middle && right < end {
				if err := budget.check(1, 0); err != nil {
					return nil, err
				}
				if from[left] <= from[right] {
					to[out] = from[left]
					left++
				} else {
					to[out] = from[right]
					right++
				}
				out++
			}
			for left < middle {
				if out%64 == 0 {
					if err := budget.check(1, 0); err != nil {
						return nil, err
					}
				}
				to[out], left, out = from[left], left+1, out+1
			}
			for right < end {
				if out%64 == 0 {
					if err := budget.check(1, 0); err != nil {
						return nil, err
					}
				}
				to[out], right, out = from[right], right+1, out+1
			}
		}
		from, to = to, from
		if width >= len(keys)-width {
			break
		}
		width *= 2
	}
	return from, nil
}

func resultRowsEqual(columns []string, left, right map[string]any) bool {
	for _, column := range columns {
		leftValue, rightValue := left[column], right[column]
		if !distinctValuesEqual(leftValue, rightValue) {
			return false
		}
	}
	return true
}

func resultRowsEqualWithBudget(columns []string, left, right map[string]any, budget *queryBudget) (bool, error) {
	for _, column := range columns {
		leftValue, rightValue := left[column], right[column]
		matched, err := valuesEqualWithBudget(leftValue, rightValue, budget, true)
		if err != nil || !matched {
			return matched, err
		}
	}
	return true, nil
}

func distinctValuesEqual(left, right any) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	switch left := left.(type) {
	case []any:
		right, ok := right.([]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for index := range left {
			if !distinctValuesEqual(left[index], right[index]) {
				return false
			}
		}
		return true
	case map[string]any:
		right, ok := right.(map[string]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for key, value := range left {
			rightValue, exists := right[key]
			if !exists || !distinctValuesEqual(value, rightValue) {
				return false
			}
		}
		return true
	default:
		return queryValuesEqual(left, right)
	}
}

func queryValueBytes(value any) uint64 {
	switch value := value.(type) {
	case boundValue:
		switch {
		case value.Node != nil:
			return queryStoredPropertyBytes(value.Node.Properties) + uint64(len(value.Node.Labels))*16
		case value.Edge != nil:
			return queryStoredPropertyBytes(value.Edge.Properties)
		case value.HasValue:
			return queryValueBytes(value.Value)
		default:
			return 8
		}
	case pathValue:
		var total uint64
		for _, n := range value.Nodes {
			total += queryValueBytes(n)
		}
		for _, e := range value.Edges {
			total += queryValueBytes(e)
		}
		return total
	case Node:
		return queryPropertyBytes(value.Properties) + uint64(len(value.Labels))*16
	case Edge:
		return queryPropertyBytes(value.Properties)

	case nil, bool, int64, float64:
		return 8
	case string:
		return uint64(len(value))
	case []byte:
		return uint64(len(value))
	case []float32:
		return uint64(len(value)) * 4
	case []any:
		bytes := uint64(len(value)) * 16
		for _, item := range value {
			bytes += queryValueBytes(item)
		}
		return bytes
	case map[string]any:
		return queryPropertyBytes(value)
	default:
		return 16
	}
}

func (expr literalExpr) eval(row queryRow, _ map[string]any, budget *queryBudget) (any, error) {
	if err := reserveExpression(budget, queryValueBytes(expr.Value)); err != nil {
		return nil, err
	}
	return store.CloneValue(expr.Value), nil
}

func (expr listLiteralExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if err := reserveExpression(budget, uint64(len(expr.Items))*16); err != nil {
		return nil, err
	}
	values := make([]any, len(expr.Items))
	for i, item := range expr.Items {
		if budget != nil {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
		}
		value, err := item.eval(row, params, budget)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}
	return values, nil
}

func (expr mapLiteralExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if err := reserveExpression(budget, uint64(len(expr.Entries))*32); err != nil {
		return nil, err
	}
	out := make(map[string]any, len(expr.Entries))
	for key, item := range expr.Entries {
		if budget != nil {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
		}
		value, err := item.eval(row, params, budget)
		if err != nil {
			return nil, err
		}
		// Query maps can contain entity bindings, like query lists. Property
		// writes normalize values separately at the storage boundary.
		out[key] = value
	}
	return out, nil
}

func (expr paramExpr) eval(_ queryRow, params map[string]any, budget *queryBudget) (any, error) {
	value, ok := params[expr.Name]
	if !ok {
		return nil, fmt.Errorf("missing query parameter %q", expr.Name)
	}
	return value, nil
}

func (expr variableExpr) eval(row queryRow, _ map[string]any, budget *queryBudget) (any, error) {
	value, ok := row.get(expr.Name)
	if !ok {
		return nil, fmt.Errorf("unknown binding %q", expr.Name)
	}
	if value.HasValue {
		if err := reserveExpression(budget, queryValueBytes(value.Value)); err != nil {
			return nil, err
		}
		return store.CloneValue(value.Value), nil
	}
	return value, nil
}

func (expr propertyExpr) eval(row queryRow, _ map[string]any, budget *queryBudget) (any, error) {
	binding, ok := row.get(expr.Var)
	if !ok {
		return nil, fmt.Errorf("unknown binding %q", expr.Var)
	}
	value, _ := propertyFromBinding(binding, expr.Property)
	if err := reserveExpression(budget, queryValueBytes(value)); err != nil {
		return nil, err
	}
	return store.CloneValue(value), nil
}

func bindingMatchesNode(row queryRow, name string, node *store.NodeRecord) bool {
	if name == "" {
		return true
	}
	binding, ok := row.get(name)
	if !ok {
		return true
	}
	return binding.Node != nil && binding.Node.ID == node.ID
}

func propertyFromBinding(binding boundValue, property string) (any, bool) {
	switch {
	case binding.Node != nil:
		value, ok := binding.Node.Properties.Lookup(property)
		return value, ok
	case binding.Edge != nil:
		value, ok := binding.Edge.Properties.Lookup(property)
		return value, ok
	case binding.HasValue:
		value, ok := binding.Value.(map[string]any)
		if !ok {
			return nil, false
		}
		prop, ok := value[property]
		return prop, ok
	default:
		return nil, false
	}
}

func (row queryRow) clone() queryRow {
	return queryRow{slots: slices.Clone(row.slots), index: row.index, Order: row.Order}
}

func compareRowBindings(left queryRow, right queryRow) int {
	leftID := lowestBindingID(left)
	rightID := lowestBindingID(right)
	switch {
	case leftID < rightID:
		return -1
	case leftID > rightID:
		return 1
	default:
		return 0
	}
}

func lowestBindingID(row queryRow) uint64 {
	var lowest uint64
	for _, binding := range row.slots {
		if !binding.Bound {
			continue
		}
		var candidate uint64
		switch {
		case binding.Node != nil:
			candidate = binding.Node.ID
		case binding.Edge != nil:
			candidate = binding.Edge.ID
		default:
			continue
		}
		if lowest == 0 || candidate < lowest {
			lowest = candidate
		}
	}
	return lowest
}

func bindingID(binding boundValue) (int64, bool) {
	switch {
	case binding.Node != nil:
		return int64(binding.Node.ID), true
	case binding.Edge != nil:
		return int64(binding.Edge.ID), true
	default:
		return 0, false
	}
}

func normalizeInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	default:
		return 0, false
	}
}

func replacementPropertyMap(value any, budget *queryBudget) (map[string]any, error) {
	props, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("property-map mutation requires map value, got %T", value)
	}
	for key, item := range props {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
		if item == nil {
			delete(props, key)
		}
	}
	return props, nil
}

func mergePropertyMap(value any) (map[string]any, error) {
	props, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("property-map mutation requires map value, got %T", value)
	}
	return props, nil
}

func mergeMutationProperties(dst *store.Properties, src map[string]any, budget *queryBudget) error {
	for key, value := range src {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		if value == nil {
			dst.Delete(key)
			continue
		}
		dst.Set(key, value)
	}
	return nil
}

func normalizeMutationValue(value any, budget *queryBudget) (any, uint64, error) {
	var temporaryBytes uint64
	reserve := func(count uint64) error {
		if err := budget.check(1, 0); err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		if err := budget.chargeTemporary(count); err != nil {
			return err
		}
		temporaryBytes = saturatingAdd(temporaryBytes, count)
		return nil
	}
	normalized, err := store.NormalizeValueWithReserve(value, reserve)
	if err != nil {
		budget.releaseTemporary(temporaryBytes)
		return nil, 0, err
	}
	return normalized, temporaryBytes, nil
}

func removeLabel(labels []string, target string, budget *queryBudget) ([]string, uint64, error) {
	if len(labels) == 0 {
		return nil, 0, nil
	}
	bytes := uint64(len(labels)) * 16
	if err := budget.check(1, 0); err != nil {
		return nil, 0, err
	}
	if err := budget.chargeTemporary(bytes); err != nil {
		return nil, 0, err
	}
	out := make([]string, 0, len(labels))
	for index, label := range labels {
		if index%64 == 0 {
			if err := budget.check(1, 0); err != nil {
				budget.releaseTemporary(bytes)
				return nil, 0, err
			}
		}
		if label != target {
			out = append(out, label)
		}
	}
	return out, bytes, nil
}

func isEscaped(text string, index int) bool {
	backslashes := 0
	for index > backslashes && text[index-backslashes-1] == '\\' {
		backslashes++
	}
	return backslashes%2 == 1
}

// cloneRetainedQueryValue detaches views before their expression scratch is
// released. Keep graph bindings internal for subsequent WITH/MATCH operations.
func cloneRetainedQueryValue(value any) any {
	switch value := value.(type) {
	case string:
		return strings.Clone(value)
	case []any:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = cloneRetainedQueryValue(item)
		}
		return items
	case map[string]any:
		items := make(map[string]any, len(value))
		for key, item := range value {
			items[strings.Clone(key)] = cloneRetainedQueryValue(item)
		}
		return items
	default:
		return store.CloneValue(value)
	}
}

func (pattern edgePattern) applyEdgeID(tx *Tx, row queryRow, id uint64, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	outputRoot := budget.rowSources(rows)
	defer outputRoot.close(budget)
	scope := budget.sourceScope()
	defer scope.close()
	return pattern.applyEdgeIDWithin(tx, row, id, rows, budget)
}

func (pattern edgePattern) applyEdgeIDWithin(tx *Tx, row queryRow, id uint64, rows []queryRow, budget *queryBudget) ([]queryRow, error) {
	edge, err := budget.readEdge(tx.graph, id)
	if err != nil {
		return nil, err
	}
	return pattern.applyEdgeRecordWithin(tx, row, edge, rows, budget)
}
