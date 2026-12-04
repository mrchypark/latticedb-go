package engine

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func parseQuery(query string) (*queryPlan, error) {
	query, err := trimQueryTerminator(query)
	if err != nil {
		return nil, err
	}
	plan, parseErr := parseQueryText(query)
	if parseErr == nil {
		if err := validateQueryPlan(plan); err != nil {
			return nil, err
		}
		plan.idOnlyTraversal = plan.idOnlyTraversalShape()
		return plan, nil
	}
	branches, all, isUnion, err := splitQueryUnion(query)
	if err != nil {
		return nil, err
	}
	if isUnion {
		return parseQueryUnion(branches, all)
	}
	return nil, parseErr
}

func validateQueryPlan(plan *queryPlan) error {
	if plan.mutates() {
		for part := plan; part != nil; part = part.next {
			if predicateHasExists(part.wherePredicate) || predicateHasExists(part.withWhere) {
				return errors.New("EXISTS cannot be combined with mutation")
			}
		}
	}
	if err := validateOptionalMatchPlan(plan); err != nil {
		return err
	}
	for current := plan; current != nil; current = current.next {
		if err := current.validateBindings(); err != nil {
			return err
		}
	}
	return nil
}

// parseQueryText parses one query part. A top-level WITH splits the text into
// the part before it and the chain parsed into plan.next.
func parseQueryText(query string) (*queryPlan, error) {
	if err := validateQueryQuotes(query); err != nil {
		return nil, err
	}
	query = normalizeQueryText(query)
	withIndex := findWithToken(query)
	head := query
	withTail := ""
	hasWith := false
	if strings.HasPrefix(query, "WITH ") {
		head = ""
		withTail = strings.TrimSpace(strings.TrimPrefix(query, "WITH "))
		hasWith = true
	} else if withIndex >= 0 {
		head = strings.TrimSpace(query[:withIndex])
		withTail = strings.TrimSpace(query[withIndex+len(" WITH "):])
		hasWith = true
	}
	var plan *queryPlan
	var err error
	switch {
	case head == "":
		if withTail == "" {
			return nil, fmt.Errorf("unsupported query %q", query)
		}
		plan = &queryPlan{}
	case strings.HasPrefix(head, "MATCH "):
		plan, err = parseMatchQuery(head)
	case strings.HasPrefix(head, "OPTIONAL MATCH "):
		plan, err = parseOptionalMatchQuery(head)
	case strings.HasPrefix(head, "CREATE "):
		plan, err = parseCreateQuery(head)
	case strings.HasPrefix(head, "MERGE "):
		plan = &queryPlan{}
		err = parseMergeTail(plan, strings.TrimSpace(strings.TrimPrefix(head, "MERGE ")))
	case strings.HasPrefix(head, "UNWIND "):
		plan, err = parseUnwindQueryPart(head, hasWith)
	case strings.HasPrefix(head, "RETURN "):
		plan = &queryPlan{}
		err = parsePlanReturn(plan, strings.TrimSpace(strings.TrimPrefix(head, "RETURN ")))
	default:
		return nil, fmt.Errorf("unsupported query %q", head)
	}
	if err != nil {
		return nil, err
	}
	if hasWith {
		if err := attachWithPart(plan, withTail); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

// attachWithPart parses `items [WHERE predicates] [ORDER BY ...] [SKIP ...] [LIMIT ...]`
// plus the part that follows it.
func attachWithPart(plan *queryPlan, text string) error {
	if text == "" {
		return errors.New("WITH must be followed by another clause")
	}
	itemsText, keyword, tail := splitOnNextClause(text, " OPTIONAL MATCH ", " MATCH ", " UNWIND ", " CREATE ", " MERGE ", " RETURN ")
	keywordIndex := -1
	if keyword != "" {
		keywordIndex = findTopLevelToken(text, keyword)
	}
	if withIndex := findWithToken(text); withIndex >= 0 && (keyword == "" || keywordIndex < 0 || withIndex < keywordIndex) {
		itemsText = strings.TrimSpace(text[:withIndex])
		keyword = " WITH "
		tail = strings.TrimSpace(text[withIndex+len(" WITH "):])
	}
	if keyword == "" {
		return errors.New("WITH must be followed by another clause")
	}
	itemsText, orders, skipExpr, limitExpr, err := parseReturnTail(itemsText)
	if err != nil {
		return err
	}
	whereText := ""
	if index := findTopLevelToken(itemsText, " WHERE "); index >= 0 {
		whereText = strings.TrimSpace(itemsText[index+len(" WHERE "):])
		itemsText = strings.TrimSpace(itemsText[:index])
	}
	clause, err := parseReturnClause(itemsText)
	if err != nil {
		return err
	}
	slots := map[string]struct{}{}
	for _, item := range clause.Projections {
		name := projectionSlotName(item)
		if _, duplicate := slots[name]; duplicate {
			return fmt.Errorf("duplicate projection name %q", name)
		}
		slots[name] = struct{}{}
	}
	if clause.CountAlias == "" && len(clause.Projections) == 0 {
		return errors.New("WITH items must be non-empty")
	}
	var predicate wherePredicate
	if whereText != "" {
		predicate, err = parseWherePredicate(whereText)
		if err != nil {
			return err
		}
		for _, item := range wherePredicateClauses(predicate) {
			if item.Kind == whereVector || item.Kind == whereFTS {
				return errors.New("vector and full-text search cannot be used in a WITH filter")
			}
		}
	}
	next, err := parseWithTail(strings.TrimSpace(keyword) + " " + strings.TrimSpace(tail))
	if err != nil {
		return err
	}
	plan.withClause = clause
	plan.withWhere = predicate
	plan.withOrder = resolveWithOrderAliases(clause, orders)
	plan.withSkipExpr = skipExpr
	plan.withLimitExpr = limitExpr
	plan.next = next
	next.inherited = withOutputNames(clause)
	next.inheritedSlots = withProjectionNames(clause)
	return nil
}

// resolveWithOrderAliases rewrites a WITH ORDER BY clause that names a
// projected alias so the comparison reads the projected row, not the source row.
func resolveWithOrderAliases(clause *returnClause, orders []orderClause) []orderClause {
	resolved := orders[:0]
	for _, order := range orders {
		if order.Kind == projectionValue {
			for _, projection := range clause.Projections {
				if projection.Alias == order.Var {
					order.Alias = projection.Alias
					break
				}
			}
		}
		resolved = append(resolved, order)
	}
	return resolved
}

// withProjectionNames lists every projected column name, including names that
// are not identifiers: they carry values across the boundary but stay
// unreferenceable.
func withProjectionNames(clause *returnClause) []string {
	if clause.CountAlias != "" {
		return []string{clause.countSlotName()}
	}
	names := make([]string, 0, len(clause.Projections))
	for _, projection := range clause.Projections {
		if name := projectionSlotName(projection); name != "" {
			names = append(names, name)
		}
	}
	return names
}

func (clause *returnClause) countSlotName() string {
	if clause.CountExported {
		return clause.CountAlias
	}
	return "\x00with:" + clause.CountAlias
}

// projectionSlotName separates exported names from private display labels.
func projectionSlotName(projection projection) string {
	if projection.ExplicitAlias && projection.Alias != "" {
		return projection.Alias
	}
	if projection.Kind == projectionValue && (projection.QuotedVar || isUnquotedIdentifierShape(projection.Var)) {
		return projection.Var
	}
	// A value that is only carried for internal use (DISTINCT, aggregation)
	// lives under a private name so no query text can reference it.
	return "\x00with:" + projection.Alias
}

// findWithToken finds the top-level WITH clause keyword, skipping the STARTS
// WITH and ENDS WITH predicate operators.
func findWithToken(text string) int {
	search := 0
	for {
		index := findTopLevelToken(text[search:], " WITH ")
		if index < 0 {
			return -1
		}
		index += search
		prefix := strings.TrimSpace(text[:index])
		operator := ""
		if strings.HasSuffix(prefix, "STARTS") {
			operator = "STARTS"
		} else if strings.HasSuffix(prefix, "ENDS") {
			operator = "ENDS"
		}
		if operator == "" {
			return index
		}
		// The operator is a standalone word: in "WEEKENDS WITH n" the ENDS is
		// part of an identifier, so the WITH really is a clause keyword.
		before := strings.TrimSuffix(prefix, operator)
		if before != "" && !isQuerySpace(before[len(before)-1]) {
			return index
		}
		search = index + len(" WITH ")
	}
}

// isQueryIdentifierChar reports whether char can appear in an unquoted identifier.
func isQueryIdentifierChar(char byte) bool {
	return char == '_' || char >= '0' && char <= '9' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
}

// parseWithTail parses the clause that follows a WITH part.
func parseWithTail(text string) (*queryPlan, error) {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "RETURN ") {
		plan := &queryPlan{}
		if err := parsePlanReturn(plan, strings.TrimSpace(strings.TrimPrefix(text, "RETURN "))); err != nil {
			return nil, err
		}
		return plan, nil
	}
	return parseQueryText(text)
}

// withOutputNames lists the binding names a WITH part publishes to the next
// part: the alias when it is a usable identifier, and nothing otherwise.
func withOutputNames(clause *returnClause) []string {
	if clause.CountAlias != "" {
		if clause.CountExported {
			return []string{clause.CountAlias}
		}
		return nil
	}
	names := make([]string, 0, len(clause.Projections))
	for _, projection := range clause.Projections {
		switch {
		case projection.ExplicitAlias && projection.Alias != "":
			names = append(names, projection.Alias)
		case projection.Kind == projectionValue && (projection.QuotedVar || isUnquotedIdentifierShape(projection.Var)):
			// A plain binding keeps its decoded name; a derived display alias such
			// as n.p never crosses the boundary.
			names = append(names, projection.Var)
		}
	}
	return names
}

// isUnquotedIdentifierShape reports whether value can be written as an unquoted
// identifier, which keeps derived display labels such as n.p out of scope.
func isUnquotedIdentifierShape(value string) bool {
	if value == "" {
		return false
	}
	for index := 0; index < len(value); index++ {
		if !isQueryIdentifierChar(value[index]) {
			return false
		}
	}
	return !(value[0] >= '0' && value[0] <= '9')
}
func parseMatchQuery(query string) (*queryPlan, error) {
	pathIndex := 0
	return parseMatchQueryWithPathIndex(query, &pathIndex)
}

func parseMatchQueryWithPathIndex(query string, pathIndex *int) (*queryPlan, error) {
	return parseMatchQueryPartWithPathIndex(query, false, pathIndex)
}

func parseOptionalMatchQuery(query string) (*queryPlan, error) {
	pathIndex := 0
	return parseMatchQueryPartWithPathIndex(query, true, &pathIndex)
}

func parseMatchQueryPartWithPathIndex(query string, optional bool, pathIndex *int) (*queryPlan, error) {
	prefix := "MATCH "
	if optional {
		prefix = "OPTIONAL MATCH "
	}
	rest := strings.TrimSpace(strings.TrimPrefix(query, prefix))
	matchText, nextKeyword, tail := splitOnNextClause(rest, " WHERE ", " OPTIONAL MATCH ", " MATCH ", " RETURN ", " SET ", " CREATE ", " MERGE ", " REMOVE ", " DETACH DELETE ", " DELETE ")
	patterns, pathBindings, err := parseMatchPatternsWithPaths(matchText, pathIndex)
	if err != nil {
		return nil, err
	}

	inlineWhere := patternPropertyClauses(patterns)
	plan := &queryPlan{matchPatterns: patterns, whereClauses: inlineWhere}

	switch nextKeyword {
	case " WHERE ":
		whereText, whereNext, afterWhere := splitOnNextClause(tail, " OPTIONAL MATCH ", " MATCH ", " RETURN ", " SET ", " CREATE ", " MERGE ", " REMOVE ", " DETACH DELETE ", " DELETE ")
		predicate, err := parseWherePredicate(whereText)
		if err != nil {
			return nil, err
		}
		if clauses, ok := flattenWhereConjunction(predicate); ok {
			plan.whereClauses = append(plan.whereClauses, clauses...)
		} else {
			for _, clause := range wherePredicateClauses(predicate) {
				if clause.Kind == whereVector || clause.Kind == whereFTS {
					return nil, errors.New("vector and full-text search cannot be combined with OR or NOT")
				}
			}
			plan.wherePredicate = predicate
		}
		nextKeyword = whereNext
		tail = afterWhere
	case " OPTIONAL MATCH ", " MATCH ":
		// Handled with the other terminal clauses below.
	case " RETURN ", " SET ", " CREATE ", " MERGE ", " REMOVE ", " DETACH DELETE ", " DELETE ", "":
	default:
		return nil, fmt.Errorf("unsupported clause after MATCH: %q", nextKeyword)
	}
	plan.matchWhereScopes = append(plan.matchWhereScopes, matchWhereScope{
		patterns:     slices.Clone(patterns),
		pathBindings: slices.Clone(pathBindings),
		clauses:      slices.Clone(plan.whereClauses),
		predicate:    plan.wherePredicate,
		optional:     optional,
	})

	switch nextKeyword {
	case " OPTIONAL MATCH ", " MATCH ":
		nextOptional := nextKeyword == " OPTIONAL MATCH "
		nextPrefix := "MATCH "
		if nextOptional {
			nextPrefix = "OPTIONAL MATCH "
		}
		next, err := parseMatchQueryPartWithPathIndex(nextPrefix+tail, nextOptional, pathIndex)
		if err != nil {
			return nil, err
		}
		plan.matchPatterns = append(plan.matchPatterns, next.matchPatterns...)
		plan.matchWhereScopes = append(plan.matchWhereScopes, next.matchWhereScopes...)
		plan.whereClauses = append(plan.whereClauses, next.whereClauses...)
		if next.wherePredicate != nil {
			if plan.wherePredicate == nil {
				plan.wherePredicate = next.wherePredicate
			} else {
				plan.wherePredicate = booleanPredicate{Operator: "AND", Items: []wherePredicate{plan.wherePredicate, next.wherePredicate}}
			}
		}
		plan.returnClause, plan.orderClauses, plan.skipExpr, plan.limitExpr = next.returnClause, next.orderClauses, next.skipExpr, next.limitExpr
		plan.setClauses, plan.createClause = next.setClauses, next.createClause
		plan.mergeClause, plan.removeClause, plan.deleteClause = next.mergeClause, next.removeClause, next.deleteClause
	case " MERGE ":
		if err := parseMergeTail(plan, tail); err != nil {
			return nil, err
		}
	case " RETURN ":
		if err := parsePlanReturn(plan, tail); err != nil {
			return nil, err
		}
	case " SET ", " CREATE ", " REMOVE ", " DETACH DELETE ", " DELETE ":
		if err := parseMutationTerminals(plan, nextKeyword, tail); err != nil {
			return nil, err
		}
	case "":
	default:
		return nil, fmt.Errorf("unsupported terminal clause %q", nextKeyword)
	}

	return plan, nil
}

func parseMutationTerminals(plan *queryPlan, keyword, tail string) error {
	for keyword != "" {
		switch keyword {
		case " RETURN ":
			return parsePlanReturn(plan, tail)
		case " SET ":
			setText, nextKeyword, nextTail := splitOnNextClause(tail, " SET ", " CREATE ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ")
			setClauses, err := parseSetClauses(setText)
			if err != nil {
				return err
			}
			plan.setClauses = append(plan.setClauses, setClauses...)
			keyword, tail = nextKeyword, nextTail
		case " CREATE ":
			if plan.createClause != nil {
				return errors.New("multiple CREATE terminal clauses are not supported")
			}
			createText, nextKeyword, nextTail := splitOnNextClause(tail, " SET ", " CREATE ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ")
			createClause, err := parseCreateClause(createText)
			if err != nil {
				return err
			}
			plan.createClause = createClause
			keyword, tail = nextKeyword, nextTail
		case " REMOVE ":
			removeText, nextKeyword, nextTail := splitOnNextClause(tail, " SET ", " CREATE ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ")
			removeClause, err := parseRemoveClause(removeText)
			if err != nil {
				return err
			}
			if plan.removeClause == nil {
				plan.removeClause = removeClause
			} else {
				plan.removeClause.Items = append(plan.removeClause.Items, removeClause.Items...)
			}
			keyword, tail = nextKeyword, nextTail
		case " DETACH DELETE ", " DELETE ":
			if plan.deleteClause != nil {
				return errors.New("multiple DELETE clauses are not supported")
			}
			deleteText, nextKeyword, nextTail := splitOnNextClause(tail, " RETURN ")
			deleteClause, err := parseDeleteClause(deleteText, keyword == " DETACH DELETE ")
			if err != nil {
				return err
			}
			plan.deleteClause = deleteClause
			keyword, tail = nextKeyword, nextTail
		default:
			return fmt.Errorf("unsupported terminal clause %q", keyword)
		}
	}
	return nil
}

func parseUnwindQuery(query string) (*queryPlan, error) {
	return parseUnwindQueryPart(query, false)
}

// parseUnwindQueryPart parses an UNWIND part. When a WITH follows, the part may
// end after its binding without a terminal clause.
func parseUnwindQueryPart(query string, allowNoTerminal bool) (*queryPlan, error) {
	rest := strings.TrimSpace(strings.TrimPrefix(query, "UNWIND "))
	exprText, keyword, tail := splitOnNextClause(rest, " AS ")
	if keyword == "" {
		return nil, fmt.Errorf("invalid UNWIND clause %q", query)
	}
	expr, err := parseValueExpr(exprText)
	if err != nil {
		return nil, err
	}

	varText, nextKeyword, afterVar := splitOnNextClause(tail, " OPTIONAL MATCH ", " MATCH ", " CREATE ", " MERGE ", " SET ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ")
	varName, err := parseQueryIdentifier(varText)
	if err != nil {
		return nil, fmt.Errorf("invalid UNWIND binding %q", query)
	}
	var plan *queryPlan
	switch nextKeyword {
	case " MATCH ":
		plan, err = parseMatchQuery("MATCH " + afterVar)
	case " OPTIONAL MATCH ":
		plan, err = parseOptionalMatchQuery("OPTIONAL MATCH " + afterVar)
	case " CREATE ":
		plan, err = parseCreateQuery("CREATE " + afterVar)
	case " MERGE ":
		plan = &queryPlan{}
		err = parseMergeTail(plan, afterVar)
	case " SET ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ":
		plan = &queryPlan{}
		err = parseMutationTerminals(plan, nextKeyword, afterVar)
	default:
		if allowNoTerminal && nextKeyword == "" {
			plan = &queryPlan{}
			break
		}
		return nil, fmt.Errorf("unsupported terminal clause %q", nextKeyword)
	}
	if err != nil {
		return nil, err
	}
	plan.unwindClause = &unwindClause{Expr: expr, Var: varName}
	return plan, nil
}

func parseCreateQuery(query string) (*queryPlan, error) {
	rest := strings.TrimSpace(strings.TrimPrefix(query, "CREATE "))
	createText, nextKeyword, tail := splitOnNextClause(rest, " SET ", " REMOVE ", " DETACH DELETE ", " DELETE ", " RETURN ")
	patterns, err := parseCreatePatterns(createText)
	if err != nil {
		return nil, err
	}

	plan := &queryPlan{createPatterns: patterns}
	if err := parseMutationTerminals(plan, nextKeyword, tail); err != nil {
		return nil, err
	}
	return plan, nil
}

func parsePlanReturn(plan *queryPlan, text string) error {
	returnText, orderClauses, skipExpr, limitExpr, err := parseReturnTail(text)
	if err != nil {
		return err
	}
	returnClause, err := parseReturnClause(returnText)
	if err != nil {
		return err
	}
	plan.returnClause = returnClause
	plan.orderClauses = resolveOrderAliases(returnClause, orderClauses)
	if returnClause.Distinct {
		for _, order := range plan.orderClauses {
			if !slices.ContainsFunc(returnClause.Projections, func(projection projection) bool {
				if projection.Kind != order.Kind {
					return false
				}
				if order.Kind == projectionExpr {
					return (order.Alias != "" && projection.Alias == order.Alias) || (order.Raw != "" && projection.Raw == order.Raw)
				}
				return projection.Var == order.Var && projection.Property == order.Property
			}) {
				return errors.New("ORDER BY expressions must be projected when RETURN DISTINCT is used")
			}
		}
	}
	plan.skipExpr = skipExpr
	plan.limitExpr = limitExpr
	return nil
}

func parseMatchPatterns(text string) ([]matchPattern, error) {
	pathIndex := 0
	return parseMatchPatternsWithPathIndex(text, &pathIndex)
}

func parseMatchPatternsWithPathIndex(text string, pathIndex *int) ([]matchPattern, error) {
	parts := splitTopLevel(text, ',')
	patterns := make([]matchPattern, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty MATCH pattern in %q", text)
		}
		currentPathIndex := *pathIndex
		*pathIndex = *pathIndex + 1
		if findTopLevelToken(part, "-[") >= 0 || findTopLevelToken(part, "<-[") >= 0 {
			path, err := parsePathPattern(part, currentPathIndex)
			if err != nil {
				return nil, err
			}
			patterns = append(patterns, path...)
			continue
		}
		pattern, err := parseNodePattern(part)
		if err != nil {
			return nil, err
		}
		if pattern.Var == "" && len(pattern.PropertyExprs) != 0 {
			pattern.Var = fmt.Sprintf("\x00node%d", currentPathIndex)
		}
		patterns = append(patterns, pattern)
	}
	return patterns, nil
}

func patternPropertyClauses(patterns []matchPattern) []*whereClause {
	var clauses []*whereClause
	appendNode := func(pattern nodePattern) {
		keys := make([]string, 0, len(pattern.PropertyExprs))
		for key := range pattern.PropertyExprs {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			clauses = append(clauses, &whereClause{Kind: whereEquals, Var: pattern.Var, Property: key, Expr: pattern.PropertyExprs[key]})
		}
	}
	for _, item := range patterns {
		switch pattern := item.(type) {
		case nodePattern:
			appendNode(pattern)
		case edgePattern:
			appendNode(pattern.Left)
			appendNode(pattern.Right)
			if pattern.VariableLength {
				continue
			}
			keys := make([]string, 0, len(pattern.PropertyExprs))
			for key := range pattern.PropertyExprs {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			for _, key := range keys {
				clauses = append(clauses, &whereClause{Kind: whereEquals, Var: pattern.EdgeVar, Property: key, Expr: pattern.PropertyExprs[key]})
			}
		}
	}
	return clauses
}

func parseNodePattern(text string) (nodePattern, error) {
	body, err := trimEnclosed(text, '(', ')')
	if err != nil {
		return nodePattern{}, err
	}

	propertyExprs := map[string]valueExpr{}
	propStart := findTopLevelRune(body, '{')
	prefix := strings.TrimSpace(body)
	if propStart >= 0 {
		propEnd := findMatchingBrace(body, propStart, '{', '}')
		if propEnd < 0 {
			return nodePattern{}, fmt.Errorf("unterminated node property map in %q", text)
		}
		parsedProps, err := parsePropertyExprMap(body[propStart+1 : propEnd])
		if err != nil {
			return nodePattern{}, err
		}
		for key, expr := range parsedProps {
			propertyExprs[key] = expr
		}
		if strings.TrimSpace(body[propEnd+1:]) != "" {
			return nodePattern{}, fmt.Errorf("unexpected text after node properties in %q", text)
		}
		prefix = strings.TrimSpace(body[:propStart])
	}

	segments := splitTopLevel(prefix, ':')
	pattern := nodePattern{PropertyExprs: propertyExprs}
	if len(segments) > 0 {
		first := strings.TrimSpace(segments[0])
		if first != "" {
			pattern.Var, err = parseQueryIdentifier(first)
			if err != nil {
				return nodePattern{}, fmt.Errorf("invalid binding %q", first)
			}
		}
	}
	for _, segment := range segments[1:] {
		labelText := strings.TrimSpace(segment)
		label, err := parseQueryIdentifier(labelText)
		if err != nil {
			return nodePattern{}, fmt.Errorf("invalid label %q", labelText)
		}
		pattern.Labels = append(pattern.Labels, label)
	}
	return pattern, nil
}

func parsePathPattern(text string, pathIndex int) ([]matchPattern, error) {
	rest := strings.TrimSpace(text)
	current, rest, err := parsePathNode(rest)
	if err != nil {
		return nil, err
	}
	if current.Var == "" {
		current.Var = fmt.Sprintf("\x00node%d-0", pathIndex)
	}

	var patterns []matchPattern
	for edgeIndex := 0; rest != ""; edgeIndex++ {
		incoming := strings.HasPrefix(rest, "<-[")
		undirected := !incoming && strings.HasPrefix(rest, "-[")
		bracket := 1
		if incoming {
			bracket = 2
		} else if !strings.HasPrefix(rest, "-[") {
			return nil, fmt.Errorf("invalid edge pattern %q", text)
		}
		closeBracket := findMatchingBrace(rest, bracket, '[', ']')
		if closeBracket < 0 {
			return nil, fmt.Errorf("unterminated edge pattern %q", text)
		}
		afterEdge := strings.TrimSpace(rest[closeBracket+1:])
		if incoming {
			if !strings.HasPrefix(afterEdge, "-") {
				return nil, fmt.Errorf("invalid incoming edge pattern %q", text)
			}
			afterEdge = strings.TrimSpace(afterEdge[1:])
		} else if strings.HasPrefix(afterEdge, "->") {
			undirected = false
			afterEdge = strings.TrimSpace(afterEdge[2:])
		} else if strings.HasPrefix(afterEdge, "-") {
			afterEdge = strings.TrimSpace(afterEdge[1:])
		} else {
			return nil, fmt.Errorf("invalid edge pattern %q", text)
		}

		next, remaining, err := parsePathNode(afterEdge)
		if err != nil {
			return nil, err
		}
		if next.Var == "" {
			next.Var = fmt.Sprintf("\x00node%d-%d", pathIndex, edgeIndex+1)
		}
		pattern, err := parseEdgeBody(rest[bracket+1 : closeBracket])
		if err != nil {
			return nil, err
		}
		if pattern.EdgeVar == "" && len(pattern.PropertyExprs) != 0 {
			pattern.EdgeVar = fmt.Sprintf("\x00edge%d-%d", pathIndex, edgeIndex)
		}
		if incoming {
			pattern.Left, pattern.Right = next, current
		} else {
			pattern.Left, pattern.Right = current, next
		}
		pattern.Undirected = undirected
		patterns = append(patterns, pattern)
		current = next
		rest = remaining
	}
	if len(patterns) == 0 {
		return nil, fmt.Errorf("invalid edge pattern %q", text)
	}
	return patterns, nil
}

func parsePathNode(text string) (nodePattern, string, error) {
	text = strings.TrimSpace(text)
	if text == "" || text[0] != '(' {
		return nodePattern{}, "", fmt.Errorf("expected node pattern in %q", text)
	}
	end := findMatchingBrace(text, 0, '(', ')')
	if end < 0 {
		return nodePattern{}, "", fmt.Errorf("unterminated node pattern in %q", text)
	}
	pattern, err := parseNodePattern(text[:end+1])
	return pattern, strings.TrimSpace(text[end+1:]), err
}

func parseEdgeBody(text string) (edgePattern, error) {
	edgeBody := strings.TrimSpace(text)
	propertyExprs := map[string]valueExpr{}
	prefix := edgeBody
	if propStart := findTopLevelRune(edgeBody, '{'); propStart >= 0 {
		propEnd := findMatchingBrace(edgeBody, propStart, '{', '}')
		if propEnd < 0 {
			return edgePattern{}, fmt.Errorf("unterminated edge property map in %q", text)
		}
		parsed, err := parsePropertyExprMap(edgeBody[propStart+1 : propEnd])
		if err != nil {
			return edgePattern{}, err
		}
		for key, expr := range parsed {
			propertyExprs[key] = expr
		}
		if strings.TrimSpace(edgeBody[propEnd+1:]) != "" {
			return edgePattern{}, fmt.Errorf("unexpected text after edge properties in %q", text)
		}
		prefix = strings.TrimSpace(edgeBody[:propStart])
	}

	pattern := edgePattern{PropertyExprs: propertyExprs}
	star := -1
	var quote byte
	for i := 0; i < len(prefix); i++ {
		if scanQueryString(prefix, i, &quote) {
			continue
		}
		if prefix[i] == '*' {
			if star >= 0 {
				return edgePattern{}, fmt.Errorf("invalid variable-length edge %q", text)
			}
			star = i
		}
	}
	if star >= 0 {
		minHops, maxHops, err := parseVariableHops(strings.TrimSpace(prefix[star+1:]))
		if err != nil {
			return edgePattern{}, err
		}
		pattern.VariableLength, pattern.MinHops, pattern.MaxHops = true, minHops, maxHops
		prefix = strings.TrimSpace(prefix[:star])
	}
	if left, right, ok := splitOperator(prefix, ":"); ok {
		varText, typeText := strings.TrimSpace(left), strings.TrimSpace(right)
		var err error
		if varText != "" {
			pattern.EdgeVar, err = parseQueryIdentifier(varText)
			if err != nil {
				return edgePattern{}, fmt.Errorf("invalid edge binding %q", varText)
			}
		}
		pattern.EdgeType, err = parseQueryIdentifier(typeText)
		if err != nil {
			return edgePattern{}, errors.New("edge type must be non-empty after colon")
		}
		pattern.edgeTypeHash = store.PagePostingTypeHash(pattern.EdgeType)
		pattern.edgeTypeHashed = true
	} else {
		varText := strings.TrimSpace(prefix)
		if varText != "" {
			var err error
			pattern.EdgeVar, err = parseQueryIdentifier(varText)
			if err != nil {
				return edgePattern{}, fmt.Errorf("invalid edge binding %q", varText)
			}
		}
	}
	return pattern, nil
}

func parseVariableHops(text string) (int, int, error) {
	parse := func(value string) (int, error) {
		if value == "" {
			return 0, errors.New("invalid variable-length edge")
		}
		for _, char := range value {
			if char < '0' || char > '9' {
				return 0, fmt.Errorf("invalid variable-length edge %q", text)
			}
		}
		n, err := strconv.Atoi(value)
		if err != nil {
			return 0, fmt.Errorf("invalid variable-length edge %q", text)
		}
		return n, nil
	}
	if text == "" {
		return 1, -1, nil
	}
	if !strings.Contains(text, "..") {
		n, err := parse(text)
		return n, n, err
	}
	if strings.Count(text, "..") != 1 {
		return 0, 0, fmt.Errorf("invalid variable-length edge %q", text)
	}
	parts := strings.Split(text, "..")
	minHops, maxHops := 1, -1
	var err error
	if parts[0] != "" {
		minHops, err = parse(parts[0])
		if err != nil {
			return 0, 0, err
		}
	}
	if parts[1] != "" {
		maxHops, err = parse(parts[1])
		if err != nil {
			return 0, 0, err
		}
	}
	if maxHops >= 0 && minHops > maxHops {
		return 0, 0, fmt.Errorf("invalid variable-length edge %q", text)
	}
	return minHops, maxHops, nil
}

func parseWherePredicate(text string) (wherePredicate, error) {
	text = strings.TrimSpace(text)
	for len(text) >= 2 && text[0] == '(' && findMatchingBrace(text, 0, '(', ')') == len(text)-1 {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	if text == "" {
		return nil, errors.New("WHERE expression must be non-empty")
	}
	if parts := splitTopLevelKeyword(text, " OR "); len(parts) > 1 {
		items := make([]wherePredicate, 0, len(parts))
		for _, part := range parts {
			item, err := parseWherePredicate(part)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		return booleanPredicate{Operator: "OR", Items: items}, nil
	}
	if parts := splitTopLevelKeyword(text, " AND "); len(parts) > 1 {
		items := make([]wherePredicate, 0, len(parts))
		for _, part := range parts {
			item, err := parseWherePredicate(part)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		return booleanPredicate{Operator: "AND", Items: items}, nil
	}
	if strings.HasPrefix(text, "NOT ") {
		item, err := parseWherePredicate(strings.TrimSpace(strings.TrimPrefix(text, "NOT ")))
		if err != nil {
			return nil, err
		}
		return notPredicate{Item: item}, nil
	}
	if strings.HasPrefix(text, "EXISTS {") || strings.HasPrefix(text, "EXISTS{") {
		return parseExistsPredicate(text)
	}
	if pred, ok, err := parseListPredicateExpr(text); err != nil {
		return nil, err
	} else if ok {
		return listPredicateWhere{Expr: pred}, nil
	}
	return parseWhereClause(text)
}

func flattenWhereConjunction(predicate wherePredicate) ([]*whereClause, bool) {
	switch predicate := predicate.(type) {
	case *whereClause:
		return []*whereClause{predicate}, true
	case booleanPredicate:
		if predicate.Operator != "AND" {
			return nil, false
		}
		var clauses []*whereClause
		for _, item := range predicate.Items {
			flat, ok := flattenWhereConjunction(item)
			if !ok {
				return nil, false
			}
			clauses = append(clauses, flat...)
		}
		return clauses, true
	default:
		return nil, false
	}
}

func wherePredicateClauses(predicate wherePredicate) []*whereClause {
	switch predicate := predicate.(type) {
	case nil, *existsPredicate, listPredicateWhere:
		return nil
	case *whereClause:
		return []*whereClause{predicate}
	case booleanPredicate:
		var clauses []*whereClause
		for _, item := range predicate.Items {
			clauses = append(clauses, wherePredicateClauses(item)...)
		}
		return clauses
	case notPredicate:
		return wherePredicateClauses(predicate.Item)
	default:
		panic("unsupported WHERE predicate")
	}
}

func parseWhereClause(text string) (*whereClause, error) {
	text = strings.TrimSpace(text)
	if prefix, ok := trimTopLevelSuffix(text, " IS NOT NULL"); ok {
		varName, property, err := parsePropertyAccess(prefix)
		if err != nil {
			leftExpr, exprErr := parseValueExpr(prefix)
			if exprErr != nil {
				return nil, err
			}
			return &whereClause{Kind: whereExpression, LeftExpr: leftExpr, Operator: whereIsNotNull}, nil
		}
		return &whereClause{Kind: whereIsNotNull, Var: varName, Property: property}, nil
	}
	if prefix, ok := trimTopLevelSuffix(text, " IS NULL"); ok {
		varName, property, err := parsePropertyAccess(prefix)
		if err != nil {
			leftExpr, exprErr := parseValueExpr(prefix)
			if exprErr != nil {
				return nil, err
			}
			return &whereClause{Kind: whereExpression, LeftExpr: leftExpr, Operator: whereIsNull}, nil
		}
		return &whereClause{Kind: whereIsNull, Var: varName, Property: property}, nil
	}
	if left, right, ok := splitOperator(text, " <=> "); ok {
		varName, property, err := parsePropertyAccess(left)
		if err != nil {
			return nil, err
		}
		expr, err := parseValueExpr(right)
		if err != nil {
			return nil, err
		}
		return &whereClause{Kind: whereVector, Var: varName, Property: property, Expr: expr}, nil
	}
	if left, right, ok := splitOperator(text, " @@ "); ok {
		varName, property, err := parsePropertyAccess(left)
		if err != nil {
			return nil, err
		}
		expr, err := parseValueExpr(right)
		if err != nil {
			return nil, err
		}
		return &whereClause{Kind: whereFTS, Var: varName, Property: property, Expr: expr}, nil
	}
	for _, operator := range []struct {
		Token string
		Kind  whereKind
	}{
		{" STARTS WITH ", whereStartsWith},
		{" ENDS WITH ", whereEndsWith},
		{" CONTAINS ", whereContains},
		{" IN ", whereIn},
		{" =~ ", whereRegex},
	} {
		if left, right, ok := splitOperator(text, operator.Token); ok {
			expr, err := parseValueExpr(right)
			if err != nil {
				return nil, err
			}
			varName, property, err := parsePropertyAccess(left)
			if err != nil {
				leftExpr, exprErr := parseValueExpr(left)
				if exprErr != nil {
					return nil, err
				}
				return &whereClause{Kind: whereExpression, LeftExpr: leftExpr, Expr: expr, Operator: operator.Kind}, nil
			}
			return &whereClause{Kind: operator.Kind, Var: varName, Property: property, Expr: expr}, nil
		}
	}
	if left, right, ok := splitOperator(text, " = "); ok {
		if varName, ok := parseBindingIDAccess(left); ok {
			expr, err := parseValueExpr(right)
			if err != nil {
				return nil, err
			}
			return &whereClause{Kind: whereBindingID, Var: varName, Expr: expr}, nil
		}
		expr, err := parseValueExpr(right)
		if err != nil {
			return nil, err
		}
		varName, property, err := parsePropertyAccess(left)
		if err != nil {
			leftExpr, exprErr := parseValueExpr(left)
			if exprErr != nil {
				return nil, err
			}
			return &whereClause{Kind: whereExpression, LeftExpr: leftExpr, Expr: expr}, nil
		}
		return &whereClause{Kind: whereEquals, Var: varName, Property: property, Expr: expr}, nil
	}
	for _, operator := range []struct {
		Token string
		Kind  whereKind
	}{
		{" <> ", whereNotEquals},
		{" <= ", whereLessEqual},
		{" >= ", whereGreaterEqual},
		{" < ", whereLess},
		{" > ", whereGreater},
	} {
		if left, right, ok := splitOperator(text, operator.Token); ok {
			expr, err := parseValueExpr(right)
			if err != nil {
				return nil, err
			}
			varName, property, err := parsePropertyAccess(left)
			if err != nil {
				leftExpr, exprErr := parseValueExpr(left)
				if exprErr != nil {
					return nil, err
				}
				return &whereClause{Kind: whereExpression, LeftExpr: leftExpr, Expr: expr, Operator: operator.Kind}, nil
			}
			return &whereClause{Kind: operator.Kind, Var: varName, Property: property, Expr: expr}, nil
		}
	}
	return nil, fmt.Errorf("unsupported WHERE clause %q", text)
}

func parseSetClause(text string) (*setClause, error) {
	if _, _, hasEquals := splitOperator(text, " = "); !hasEquals {
		if _, _, hasMerge := splitOperator(text, " += "); !hasMerge {
			left, right, ok := splitOperator(text, ":")
			varName, varErr := parseQueryIdentifier(left)
			label, labelErr := parseQueryIdentifier(right)
			if !ok || varErr != nil || labelErr != nil {
				return nil, fmt.Errorf("unsupported SET clause %q", text)
			}
			return &setClause{Kind: setLabel, Var: varName, Label: label}, nil
		}
	}
	if left, right, ok := splitOperator(text, " += "); ok {
		name, err := parseQueryIdentifier(left)
		if err != nil {
			return nil, fmt.Errorf("invalid SET merge target %q", left)
		}
		expr, err := parseValueExpr(right)
		if err != nil {
			return nil, err
		}
		return &setClause{Kind: setMerge, Var: name, Expr: expr}, nil
	}

	left, right, ok := splitOperator(text, " = ")
	if !ok {
		return nil, fmt.Errorf("unsupported SET clause %q", text)
	}
	expr, err := parseValueExpr(right)
	if err != nil {
		return nil, err
	}
	if varName, property, err := parsePropertyAccess(left); err == nil {
		return &setClause{Kind: setProperty, Var: varName, Property: property, Expr: expr}, nil
	}
	name, err := parseQueryIdentifier(left)
	if err != nil {
		return nil, fmt.Errorf("invalid SET target %q", left)
	}
	return &setClause{Kind: setReplace, Var: name, Expr: expr}, nil
}

func parseSetClauses(text string) ([]*setClause, error) {
	parts := splitTopLevel(text, ',')
	clauses := make([]*setClause, 0, len(parts))
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return nil, fmt.Errorf("invalid SET clause %q", text)
		}
		clause, err := parseSetClause(part)
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, clause)
	}
	return clauses, nil
}

func parseCreateClause(text string) (*createClause, error) {
	patterns, err := parseCreatePatterns(text)
	if err != nil {
		return nil, err
	}
	return &createClause{Patterns: patterns}, nil
}

func parseCreatePatterns(text string) ([]createPatternClause, error) {
	parts := splitTopLevel(text, ',')
	patterns := make([]createPatternClause, 0, len(parts))
	for pathIndex, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("invalid CREATE clause %q", text)
		}
		var path []matchPattern
		var err error
		if findTopLevelToken(part, "-[") >= 0 || findTopLevelToken(part, "<-[") >= 0 {
			// parsePathPattern uses its path index to create hidden bindings for
			// anonymous nodes and edges. Keep CREATE's hidden namespace disjoint
			// from MATCH so anonymous CREATE endpoints can never reuse matched rows.
			path, err = parsePathPattern(part, -pathIndex-1)
		} else {
			var node nodePattern
			node, err = parseNodePattern(part)
			if node.Var == "" {
				node.Var = fmt.Sprintf("\x00create%d", pathIndex)
			}
			path = []matchPattern{node}
		}
		if err != nil {
			return nil, err
		}
		created := createPatternClause{}
		seenNodes := map[string]bool{}
		addNode := func(node nodePattern) error {
			if seenNodes[node.Var] {
				if len(node.Labels) != 0 || len(node.Properties) != 0 || len(node.PropertyExprs) != 0 {
					return fmt.Errorf("repeated CREATE node %q cannot add labels or properties", node.Var)
				}
				return nil
			}
			created.Nodes = append(created.Nodes, node)
			seenNodes[node.Var] = true
			return nil
		}
		for _, item := range path {
			switch pattern := item.(type) {
			case nodePattern:
				if err := addNode(pattern); err != nil {
					return nil, err
				}
			case edgePattern:
				if pattern.VariableLength || pattern.Undirected || pattern.EdgeType == "" {
					return nil, fmt.Errorf("invalid CREATE path %q", part)
				}
				for _, node := range []nodePattern{pattern.Left, pattern.Right} {
					if err := addNode(node); err != nil {
						return nil, err
					}
				}
				created.Edges = append(created.Edges, pattern)
			}
		}
		patterns = append(patterns, created)
	}
	return patterns, nil
}

func parseCreateNodeClause(text string) (*createNodeClause, error) {
	body, err := trimEnclosed(text, '(', ')')
	if err != nil {
		return nil, err
	}

	props := map[string]valueExpr{}
	propStart := findTopLevelRune(body, '{')
	prefix := strings.TrimSpace(body)
	if propStart >= 0 {
		propEnd := findMatchingBrace(body, propStart, '{', '}')
		if propEnd < 0 {
			return nil, fmt.Errorf("unterminated CREATE property map in %q", text)
		}
		parsedProps, err := parsePropertyExprMap(body[propStart+1 : propEnd])
		if err != nil {
			return nil, err
		}
		props = parsedProps
		if strings.TrimSpace(body[propEnd+1:]) != "" {
			return nil, fmt.Errorf("unexpected text after CREATE node properties in %q", text)
		}
		prefix = strings.TrimSpace(body[:propStart])
	}

	segments := splitTopLevel(prefix, ':')
	clause := &createNodeClause{Props: props}
	if len(segments) > 0 {
		first := strings.TrimSpace(segments[0])
		if first != "" {
			clause.Var, err = parseQueryIdentifier(first)
			if err != nil {
				return nil, fmt.Errorf("invalid binding %q", first)
			}
		}
	}
	for _, segment := range segments[1:] {
		labelText := strings.TrimSpace(segment)
		label, err := parseQueryIdentifier(labelText)
		if err != nil {
			return nil, fmt.Errorf("invalid label %q", labelText)
		}
		clause.Labels = append(clause.Labels, label)
	}
	return clause, nil
}

func parseDeleteClause(text string, detach bool) (*deleteClause, error) {
	parts := splitTopLevel(text, ',')
	vars := make([]string, 0, len(parts))
	for _, part := range parts {
		name, err := parseQueryIdentifier(part)
		if err != nil {
			return nil, fmt.Errorf("invalid DELETE clause %q", text)
		}
		vars = append(vars, name)
	}
	if len(vars) == 0 {
		return nil, fmt.Errorf("invalid DELETE clause %q", text)
	}
	return &deleteClause{Vars: vars, Detach: detach}, nil
}

func parseRemoveClause(text string) (*removeClause, error) {
	parts := splitTopLevel(text, ',')
	items := make([]removeItem, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("invalid REMOVE clause %q", text)
		}
		if varName, property, err := parsePropertyAccess(part); err == nil {
			items = append(items, removeItem{Var: varName, Property: property})
			continue
		}
		left, right, ok := splitOperator(part, ":")
		if !ok {
			return nil, fmt.Errorf("invalid REMOVE clause item %q", part)
		}
		varName, varErr := parseQueryIdentifier(left)
		label, labelErr := parseQueryIdentifier(right)
		if varErr != nil || labelErr != nil {
			return nil, fmt.Errorf("invalid REMOVE clause item %q", part)
		}
		items = append(items, removeItem{Var: varName, Label: label})
	}
	return &removeClause{Items: items}, nil
}

func parseReturnClause(text string) (*returnClause, error) {
	text = strings.TrimSpace(text)
	distinct := strings.HasPrefix(text, "DISTINCT ")
	if distinct {
		text = strings.TrimSpace(strings.TrimPrefix(text, "DISTINCT "))
	}
	if strings.HasPrefix(text, "count(") {
		closeIdx := findMatchingBrace(text, len("count")-1, '(', ')')
		if closeIdx < 0 {
			return nil, fmt.Errorf("invalid count return %q", text)
		}
		derivedAlias := strings.TrimSpace(text[:closeIdx+1])
		countVarText := strings.TrimSpace(text[len("count("):closeIdx])
		countVar := countVarText
		if countVarText != "*" {
			parsed, err := parseQueryIdentifier(countVarText)
			if err != nil || isQueryKeywordLiteral(countVarText) {
				// count(expression) is evaluated as an aggregate projection.
				countVar = ""
			} else {
				countVar = parsed
			}
		}
		if countVar != "" {
			rest := strings.TrimSpace(text[closeIdx+1:])
			single := rest == "" || strings.HasPrefix(rest, "AS ") && !strings.Contains(rest, ",")
			if single && rest == "" {
				return &returnClause{
					CountVar:   countVar,
					CountAlias: derivedAlias,
					Distinct:   distinct,
				}, nil
			}
			if single {
				alias, err := parseQueryIdentifier(strings.TrimSpace(strings.TrimPrefix(rest, "AS ")))
				if err != nil {
					return nil, fmt.Errorf("invalid count alias %q", rest)
				}
				return &returnClause{
					CountVar:      countVar,
					CountAlias:    alias,
					CountExported: true,
					Distinct:      distinct,
				}, nil
			}
			// A multi-item list falls through to the general projection parser,
			// where count becomes an aggregate projection.
		}
	}

	parts := splitTopLevel(text, ',')
	projections := make([]projection, 0, len(parts))
	aliases := map[string]struct{}{}
	for _, part := range parts {
		exprText := strings.TrimSpace(part)
		if exprText == "" {
			return nil, errors.New("RETURN projection must be non-empty")
		}
		alias := exprText
		explicitAlias := false
		if expression, name, ok := splitOperator(exprText, " AS "); ok {
			exprText = strings.TrimSpace(expression)
			var err error
			alias, err = parseQueryIdentifier(name)
			if err != nil {
				return nil, fmt.Errorf("invalid RETURN alias %q", alias)
			}
			explicitAlias = true
		}
		if exprText == "" || alias == "" {
			return nil, fmt.Errorf("invalid RETURN projection %q", part)
		}
		if _, duplicate := aliases[alias]; duplicate {
			return nil, fmt.Errorf("duplicate RETURN alias %q", alias)
		}
		aliases[alias] = struct{}{}
		if varName, ok := parseBindingIDAccess(exprText); ok {
			projections = append(projections, projection{
				Kind:          projectionBindingID,
				Var:           varName,
				Alias:         alias,
				ExplicitAlias: explicitAlias,
			})
			continue
		}
		if aggregate, ok, err := parseAggregateProjection(exprText); err != nil {
			return nil, err
		} else if ok {
			aggregate.Alias = alias
			aggregate.ExplicitAlias = explicitAlias
			projections = append(projections, aggregate)
			continue
		}
		if name, property, err := parsePropertyAccess(exprText); err == nil {
			projections = append(projections, projection{
				Kind:          projectionProperty,
				Var:           name,
				Property:      property,
				Alias:         alias,
				ExplicitAlias: explicitAlias,
			})
			continue
		}
		if name, err := parseQueryIdentifier(exprText); err != nil || isQueryKeywordLiteral(exprText) {
			expr, exprErr := parseValueExpr(exprText)
			if exprErr != nil {
				return nil, fmt.Errorf("invalid RETURN projection %q: %w", exprText, exprErr)
			}
			projections = append(projections, projection{
				Kind:          projectionExpr,
				Expr:          expr,
				Alias:         alias,
				Raw:           exprText,
				ExplicitAlias: explicitAlias,
			})
		} else {
			projections = append(projections, projection{
				Kind:          projectionValue,
				Var:           name,
				Alias:         alias,
				ExplicitAlias: explicitAlias,
				QuotedVar:     strings.HasPrefix(exprText, "`"),
			})
		}
	}
	return &returnClause{Projections: projections, Distinct: distinct}, nil
}

func isQueryKeywordLiteral(text string) bool {
	return text == "null" || text == "true" || text == "false"
}

// parseAggregateProjection parses `name(expression)` for an aggregate function
// name, accepting `count(*)` as the row-count form.
func parseAggregateProjection(text string) (projection, bool, error) {
	open := findTopLevelRune(text, '(')
	if open <= 0 || findMatchingBrace(text, open, '(', ')') != len(text)-1 {
		return projection{}, false, nil
	}
	name, err := parseQueryIdentifier(text[:open])
	if err != nil {
		return projection{}, false, nil
	}
	kind, ok := aggregateKindFor(name)
	if !ok {
		return projection{}, false, nil
	}
	inner := strings.TrimSpace(text[open+1 : len(text)-1])
	distinct := strings.HasPrefix(inner, "DISTINCT ")
	if distinct {
		inner = strings.TrimSpace(strings.TrimPrefix(inner, "DISTINCT "))
		if inner == "*" {
			return projection{}, false, fmt.Errorf("DISTINCT * is not valid for %s", name)
		}
	}
	if kind == aggregateCount && inner == "*" {
		return projection{Kind: projectionAggregate, Aggregate: kind, CountAll: true}, true, nil
	}
	expr, err := parseValueExpr(inner)
	if err != nil {
		return projection{}, false, fmt.Errorf("invalid %s argument %q: %w", name, inner, err)
	}
	return projection{Kind: projectionAggregate, Aggregate: kind, Expr: expr, Distinct: distinct}, true, nil
}

// hasAggregates reports whether any projection folds rows into an aggregate.
func (clause *returnClause) hasAggregates() bool {
	for _, projection := range clause.Projections {
		if projection.Kind == projectionAggregate {
			return true
		}
	}
	return false
}

func parseReturnTail(text string) (string, []orderClause, valueExpr, valueExpr, error) {
	returnText, keyword, tail := splitOnNextClause(text, " ORDER BY ", " SKIP ", " LIMIT ")
	var clauses []orderClause
	if keyword == " ORDER BY " {
		orderText, next, afterOrder := splitOnNextClause(tail, " SKIP ", " LIMIT ")
		var err error
		clauses, err = parseOrderClauses(orderText)
		if err != nil {
			return "", nil, nil, nil, err
		}
		keyword, tail = next, afterOrder
	}

	var skipExpr, limitExpr valueExpr
	var err error
	if keyword == " SKIP " {
		skipText, next, afterSkip := splitOnNextClause(tail, " LIMIT ")
		skipExpr, err = parsePaginationExpr("SKIP", skipText)
		if err != nil {
			return "", nil, nil, nil, err
		}
		keyword, tail = next, afterSkip
	}
	if keyword == " LIMIT " {
		limitExpr, err = parsePaginationExpr("LIMIT", tail)
		if err != nil {
			return "", nil, nil, nil, err
		}
		keyword = ""
	}
	if keyword != "" {
		return "", nil, nil, nil, fmt.Errorf("unsupported RETURN clause %q", keyword)
	}
	return returnText, clauses, skipExpr, limitExpr, nil
}

func resolveOrderAliases(clause *returnClause, orders []orderClause) []orderClause {
	resolved := orders[:0]
	for _, order := range orders {
		if order.Kind != projectionValue {
			resolved = append(resolved, order)
			continue
		}
		if clause.CountAlias == order.Var {
			continue
		}
		for _, projection := range clause.Projections {
			if projection.Alias == order.Var {
				order.Kind = projection.Kind
				order.Var = projection.Var
				order.Property = projection.Property
				order.Expr = projection.Expr
				order.Raw = projection.Raw
				order.Alias = projection.Alias
				break
			}
		}
		if order.Alias == "" {
			for _, projection := range clause.Projections {
				if projection.Kind == order.Kind && projection.Var == order.Var && projection.Property == order.Property {
					order.Alias = projection.Alias
					break
				}
			}
		}
		resolved = append(resolved, order)
	}
	return resolved
}

func parseOrderClauses(text string) ([]orderClause, error) {
	parts := splitTopLevel(text, ',')
	clauses := make([]orderClause, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		clause := orderClause{}
		if trimmed, ok := trimTopLevelSuffix(part, " DESC"); ok {
			part = trimmed
			clause.Desc = true
		} else if trimmed, ok := trimTopLevelSuffix(part, " ASC"); ok {
			part = trimmed
		}
		if name, ok := parseBindingIDAccess(part); ok {
			clause.Kind = projectionBindingID
			clause.Var = name
		} else if name, property, err := parsePropertyAccess(part); err == nil {
			clause.Kind = projectionProperty
			clause.Var = name
			clause.Property = property
		} else if name, err := parseQueryIdentifier(part); err == nil {
			clause.Kind = projectionValue
			clause.Var = name
		} else if expr, err := parseValueExpr(part); err == nil {
			clause.Kind = projectionExpr
			clause.Expr = expr
			clause.Raw = part
		} else {
			return nil, fmt.Errorf("invalid ORDER BY expression %q", part)
		}
		clauses = append(clauses, clause)
	}
	if len(clauses) == 0 {
		return nil, errors.New("ORDER BY expression must be non-empty")
	}
	return clauses, nil
}

func (clause orderClause) eval(row queryRow, budget *queryBudget) (any, error) {
	if clause.Kind == projectionExpr && clause.Expr != nil {
		var params map[string]any
		var initialBytes uint64
		if budget != nil {
			params = budget.params
			initialBytes = uint64(budget.bytes)
		}
		value, err := evalQueryExpr(clause.Expr, row, params, budget)
		if budget != nil {
			budget.releaseTemporary(uint64(budget.bytes) - initialBytes)
		}
		if err != nil {
			return nil, err
		}
		return orderComparable(value), nil
	}
	return clause.value(row), nil
}

func (clause orderClause) value(row queryRow) any {
	if clause.Var == "" && clause.Alias != "" {
		binding, ok := row.get(clause.Alias)
		if !ok {
			return nil
		}
		return orderComparable(binding)
	}
	binding, ok := row.get(clause.Var)
	if !ok {
		return nil
	}
	switch clause.Kind {
	case projectionBindingID:
		value, _ := bindingID(binding)
		return value
	case projectionProperty:
		value, _ := propertyFromBinding(binding, clause.Property)
		return value
	case projectionValue:
		if binding.HasValue {
			return binding.Value
		}
		return bindingIDValue(binding)
	default:
		return nil
	}
}

func bindingIDValue(binding boundValue) any {
	value, ok := bindingID(binding)
	if !ok {
		return nil
	}
	return value
}

// orderComparable unwraps entity references without cloning their properties.
func orderComparable(value any) any {
	switch value := value.(type) {
	case boundValue:
		if value.HasValue {
			return orderComparable(value.Value)
		}
		return bindingIDValue(value)
	case Node:
		return int64(value.ID)
	case Edge:
		return int64(value.ID)
	default:
		return value
	}
}

func compareOrderValues(left, right any) int {
	left, right = orderComparable(left), orderComparable(right)
	leftRank, rightRank := orderValueRank(left), orderValueRank(right)
	if leftRank != rightRank {
		return cmp.Compare(leftRank, rightRank)
	}
	switch leftRank {
	case orderNumber:
		return compareOrderNumbers(left, right)
	case orderBool:
		if left.(bool) == right.(bool) {
			return 0
		}
		if !left.(bool) {
			return -1
		}
		return 1
	case orderString:
		return strings.Compare(left.(string), right.(string))
	case orderBytes:
		return bytes.Compare(left.([]byte), right.([]byte))
	case orderVector:
		return slices.Compare(left.([]float32), right.([]float32))
	case orderList:
		return slices.CompareFunc(left.([]any), right.([]any), compareOrderValues)
	case orderMap:
		return compareOrderMap(left.(map[string]any), right.(map[string]any))
	default:
		return 0
	}
}

type orderValueKind uint8

const (
	orderNumber orderValueKind = iota
	orderBool
	orderString
	orderBytes
	orderVector
	orderList
	orderMap
	orderNull
)

func orderValueRank(value any) orderValueKind {
	if value == nil {
		return orderNull
	}
	if _, ok := normalizeInt64(value); ok {
		return orderNumber
	}
	switch value.(type) {
	case float64:
		return orderNumber
	case bool:
		return orderBool
	case string:
		return orderString
	case []byte:
		return orderBytes
	case []float32:
		return orderVector
	case []any:
		return orderList
	case map[string]any:
		return orderMap
	default:
		panic(fmt.Sprintf("unsupported normalized query value %T", value))
	}
}

func compareOrderNumbers(left, right any) int {
	leftFloat, leftIsFloat := left.(float64)
	rightFloat, rightIsFloat := right.(float64)
	if leftIsFloat && math.IsNaN(leftFloat) {
		if rightIsFloat && math.IsNaN(rightFloat) {
			return 0
		}
		return -1
	}
	if rightIsFloat && math.IsNaN(rightFloat) {
		return 1
	}
	comparison, _ := compareQueryValues(left, right)
	return comparison
}

func compareOrderMap(left, right map[string]any) int {
	leftKeys, rightKeys := slices.Sorted(maps.Keys(left)), slices.Sorted(maps.Keys(right))
	for index := range min(len(leftKeys), len(rightKeys)) {
		if comparison := strings.Compare(leftKeys[index], rightKeys[index]); comparison != 0 {
			return comparison
		}
		if comparison := compareOrderValues(left[leftKeys[index]], right[rightKeys[index]]); comparison != 0 {
			return comparison
		}
	}
	return cmp.Compare(len(leftKeys), len(rightKeys))
}

func (plan *queryPlan) compareOrderedRows(left, right queryRow) int {
	for _, clause := range plan.orderClauses {
		comparison := compareOrderValues(clause.value(left), clause.value(right))
		if clause.Desc {
			comparison = -comparison
		}
		if comparison != 0 {
			return comparison
		}
	}
	return compareRowBindings(left, right)
}

func (plan *queryPlan) compareOrderedQueryRows(left, right orderedQueryRow) int {
	return cmp.Or(plan.compareOrderedRows(left.row, right.row), cmp.Compare(left.sequence, right.sequence))
}

func parseValueExpr(text string) (valueExpr, error) {
	text = strings.TrimSpace(text)
	if number, ok := parseQueryNumber(text); ok {
		return literalExpr{Value: number}, nil
	}
	if expr, ok, err := parseCaseExpr(text); err != nil {
		return nil, err
	} else if ok {
		return expr, nil
	}
	if expr, ok, err := parseCountSubqueryExpr(text); err != nil {
		return nil, err
	} else if ok {
		return expr, nil
	}
	if expr, ok, err := parseArithmeticExpr(text); err != nil {
		return nil, err
	} else if ok {
		return expr, nil
	}
	if expr, ok, err := parseSubscriptExpr(text); err != nil {
		return nil, err
	} else if ok {
		return expr, nil
	}
	switch {
	case text == "":
		return nil, errors.New("value expression must be non-empty")
	case text == "null":
		return literalExpr{Value: nil}, nil
	case text == "true":
		return literalExpr{Value: true}, nil
	case text == "false":
		return literalExpr{Value: false}, nil
	case strings.HasPrefix(text, "$"):
		name := strings.TrimPrefix(text, "$")
		if name == "" || name != strings.TrimSpace(name) {
			return nil, fmt.Errorf("invalid parameter %q", text)
		}
		name, err := parseQueryIdentifier(name)
		if err != nil {
			return nil, fmt.Errorf("invalid parameter %q", text)
		}
		return paramExpr{Name: name}, nil
	case strings.HasPrefix(text, "["):
		if expr, ok, err := parseListComprehension(text); err != nil {
			return nil, err
		} else if ok {
			return expr, nil
		}
		if findMatchingBrace(text, 0, '[', ']') != len(text)-1 {
			return nil, fmt.Errorf("invalid list expression %q", text)
		}
		list := listLiteralExpr{}
		body := strings.TrimSpace(text[1 : len(text)-1])
		if body != "" {
			for _, part := range splitTopLevel(body, ',') {
				item, err := parseValueExpr(part)
				if err != nil {
					return nil, err
				}
				list.Items = append(list.Items, item)
			}
		}
		return list, nil
	case strings.HasPrefix(text, "{") && strings.HasSuffix(text, "}"):
		entries, err := parsePropertyExprMap(strings.TrimSpace(text[1 : len(text)-1]))
		if err != nil {
			return nil, err
		}
		return mapLiteralExpr{Entries: entries}, nil
	case strings.HasPrefix(text, "\"") || strings.HasPrefix(text, "'"):
		unquoted, err := unquoteQueryString(text)
		if err != nil {
			return nil, err
		}
		return literalExpr{Value: unquoted}, nil
	default:
		if expr, ok, err := parseListPredicateExpr(text); err != nil {
			return nil, err
		} else if ok {
			return expr, nil
		}
		if expr, ok, err := parseMapProjectionExpr(text); err != nil {
			return nil, err
		} else if ok {
			return expr, nil
		}
		if call, ok, err := parseCallExpr(text); err != nil {
			return nil, err
		} else if ok {
			return call, nil
		}
		if name, property, err := parsePropertyAccess(text); err == nil {
			return propertyExpr{Var: name, Property: property}, nil
		}
		name, err := parseQueryIdentifier(text)
		if err != nil {
			return nil, fmt.Errorf("invalid value expression %q", text)
		}
		return variableExpr{Name: name}, nil
	}
}

func parseQueryNumber(text string) (any, bool) {
	index := 0
	if index < len(text) && (text[index] == '+' || text[index] == '-') {
		index++
	}
	digits := 0
	for index < len(text) && text[index] >= '0' && text[index] <= '9' {
		index++
		digits++
	}
	hasDot := index < len(text) && text[index] == '.'
	if hasDot {
		index++
		for index < len(text) && text[index] >= '0' && text[index] <= '9' {
			index++
			digits++
		}
	}
	hasExponent := index < len(text) && (text[index] == 'e' || text[index] == 'E')
	if hasExponent {
		index++
		if index < len(text) && (text[index] == '+' || text[index] == '-') {
			index++
		}
		exponentStart := index
		for index < len(text) && text[index] >= '0' && text[index] <= '9' {
			index++
		}
		if exponentStart == index {
			return nil, false
		}
	}
	if digits == 0 || index != len(text) {
		return nil, false
	}
	if !hasDot && !hasExponent {
		value, err := strconv.ParseInt(text, 10, 64)
		return value, err == nil
	}
	value, err := strconv.ParseFloat(text, 64)
	return value, err == nil
}

// parseCallExpr parses `name(arg, ...)` into a callExpr. It reports ok=false for
// text that is not a single well-formed call so other value expressions keep
// their existing meaning.
func parseCallExpr(text string) (callExpr, bool, error) {
	open := findTopLevelRune(text, '(')
	if open <= 0 || findMatchingBrace(text, open, '(', ')') != len(text)-1 {
		return callExpr{}, false, nil
	}
	name, err := parseQueryIdentifier(text[:open])
	if err != nil {
		return callExpr{}, false, nil
	}
	argsText := strings.TrimSpace(text[open+1 : len(text)-1])
	var args []valueExpr
	if argsText != "" {
		parts := splitTopLevel(argsText, ',')
		args = make([]valueExpr, 0, len(parts))
		for _, part := range parts {
			arg, err := parseValueExpr(part)
			if err != nil {
				return callExpr{}, false, fmt.Errorf("invalid argument in %s: %w", name, err)
			}
			args = append(args, arg)
		}
	}
	call := callExpr{Name: name, Args: args}
	if err := validateCallExpr(call); err != nil {
		return callExpr{}, false, err
	}
	return call, true, nil
}

func unquoteQueryString(text string) (string, error) {
	if strings.HasPrefix(text, "\"") {
		return strconv.Unquote(text)
	}
	if len(text) < 2 || text[len(text)-1] != '\'' {
		return "", fmt.Errorf("unterminated string literal %q", text)
	}
	remaining := text[1 : len(text)-1]
	var value strings.Builder
	for remaining != "" {
		char, _, tail, err := strconv.UnquoteChar(remaining, '\'')
		if err != nil {
			return "", err
		}
		value.WriteRune(char)
		remaining = tail
	}
	return value.String(), nil
}

func parsePropertyExprMap(text string) (map[string]valueExpr, error) {
	out := make(map[string]valueExpr)
	if strings.TrimSpace(text) == "" {
		return out, nil
	}
	for _, part := range splitTopLevel(text, ',') {
		key, rawValue, err := splitPropertyAssignment(part)
		if err != nil {
			return nil, err
		}
		expr, err := parseValueExpr(rawValue)
		if err != nil {
			return nil, err
		}
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("duplicate map key %q", key)
		}
		out[key] = expr
	}
	return out, nil
}

func splitPropertyAssignment(text string) (string, string, error) {
	key, value, ok := splitOperator(text, ":")
	if !ok {
		return "", "", fmt.Errorf("invalid property assignment %q", text)
	}
	keyText := strings.TrimSpace(key)
	key, err := parseQueryIdentifier(keyText)
	if err != nil {
		return "", "", fmt.Errorf("invalid property key %q", keyText)
	}
	return key, strings.TrimSpace(value), nil
}

func parsePropertyAccess(text string) (string, string, error) {
	text = strings.TrimSpace(text)
	index := findTopLevelToken(text, ".")
	if index < 0 || findTopLevelToken(text[index+1:], ".") >= 0 {
		return "", "", fmt.Errorf("invalid property access %q", text)
	}
	variable, err := parseQueryIdentifier(text[:index])
	if err != nil {
		return "", "", fmt.Errorf("invalid property access %q", text)
	}
	property, err := parseQueryIdentifier(text[index+1:])
	if err != nil {
		return "", "", fmt.Errorf("invalid property access %q", text)
	}
	return variable, property, nil
}

func parseBindingIDAccess(text string) (string, bool) {
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "id(") || findMatchingBrace(text, 2, '(', ')') != len(text)-1 {
		return "", false
	}
	name, err := parseQueryIdentifier(text[len("id(") : len(text)-1])
	if err != nil {
		return "", false
	}
	return name, true
}

func parseQueryIdentifier(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("identifier must be non-empty")
	}
	if value[0] != '`' {
		if !isASCIIQueryIdentifier(value) {
			return "", fmt.Errorf("invalid identifier %q", value)
		}
		return value, nil
	}
	if len(value) < 2 || value[len(value)-1] != '`' {
		return "", fmt.Errorf("unterminated identifier %q", value)
	}
	var decoded strings.Builder
	for index := 1; index < len(value)-1; index++ {
		if value[index] == 0 {
			return "", errors.New("identifier contains NUL")
		}
		if value[index] != '`' {
			decoded.WriteByte(value[index])
			continue
		}
		if index+1 >= len(value)-1 || value[index+1] != '`' {
			return "", fmt.Errorf("invalid identifier %q", value)
		}
		decoded.WriteByte('`')
		index++
	}
	if decoded.Len() == 0 || !utf8.ValidString(decoded.String()) {
		return "", fmt.Errorf("invalid identifier %q", value)
	}
	return decoded.String(), nil
}

func isASCIIQueryIdentifier(value string) bool {
	for index, char := range []byte(value) {
		if char == '_' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || index > 0 && char >= '0' && char <= '9' {
			continue
		}
		return false
	}
	return value != ""
}

// isQueryIdentifier validates a decoded identifier stored in a query plan.
func isQueryIdentifier(value string) bool {
	return value != "" && utf8.ValidString(value) && !strings.ContainsRune(value, '\x00')
}

func splitOperator(text string, operator string) (string, string, bool) {
	index := findTopLevelToken(text, operator)
	if index < 0 {
		return "", "", false
	}
	return strings.TrimSpace(text[:index]), strings.TrimSpace(text[index+len(operator):]), true
}

func findTopLevelToken(text, token string) int {
	var quote byte
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0
	for index := 0; index < len(text); index++ {
		if scanQueryString(text, index, &quote) {
			continue
		}
		if braceDepth == 0 && bracketDepth == 0 && parenDepth == 0 && strings.HasPrefix(text[index:], token) {
			return index
		}
		switch text[index] {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}
	}
	return -1
}

func trimTopLevelSuffix(text, suffix string) (string, bool) {
	text = strings.TrimSpace(text)
	index := -1
	var quote byte
	braceDepth, bracketDepth, parenDepth := 0, 0, 0
	for i := 0; i < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}
		if braceDepth == 0 && bracketDepth == 0 && parenDepth == 0 && strings.HasPrefix(text[i:], suffix) {
			index = i
		}
	}
	if index < 0 || index+len(suffix) != len(text) {
		return text, false
	}
	return strings.TrimSpace(text[:index]), true
}

func splitOnNextClause(input string, keywords ...string) (string, string, string) {
	var quote byte
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0
	for i := 0; i < len(input); i++ {
		if scanQueryString(input, i, &quote) {
			continue
		}
		switch input[i] {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}
		if braceDepth != 0 || bracketDepth != 0 || parenDepth != 0 {
			continue
		}
		for _, keyword := range keywords {
			if strings.HasPrefix(input[i:], keyword) {
				return strings.TrimSpace(input[:i]), keyword, strings.TrimSpace(input[i+len(keyword):])
			}
		}
	}
	return strings.TrimSpace(input), "", ""
}

func parsePaginationExpr(name, text string) (valueExpr, error) {
	expr, err := parseValueExpr(text)
	if err != nil {
		return nil, fmt.Errorf("invalid %s %q", name, text)
	}
	switch expr := expr.(type) {
	case paramExpr:
		return expr, nil
	case literalExpr:
		value, ok := normalizeInt64(expr.Value)
		if ok && value >= 0 && uint64(value) <= uint64(^uint(0)>>1) {
			return expr, nil
		}
	}
	return nil, fmt.Errorf("invalid %s %q", name, text)
}

func paginationValue(name string, expr valueExpr, params map[string]any) (int, error) {
	if expr == nil {
		return 0, nil
	}
	value, err := expr.eval(queryRow{}, params, nil)
	if err != nil {
		return 0, err
	}
	integer, ok := normalizeInt64(value)
	if !ok || integer < 0 || uint64(integer) > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("%s requires a non-negative integer, got %v", name, value)
	}
	return int(integer), nil
}

func trimEnclosed(text string, open byte, close byte) (string, error) {
	text = strings.TrimSpace(text)
	if len(text) < 2 || text[0] != open || text[len(text)-1] != close {
		return "", fmt.Errorf("expected %c...%c, got %q", open, close, text)
	}
	if end := findMatchingBrace(text, 0, open, close); end != len(text)-1 {
		return "", fmt.Errorf("unexpected text after %c...%c in %q", open, close, text)
	}
	return strings.TrimSpace(text[1 : len(text)-1]), nil
}

func splitTopLevel(text string, separator rune) []string {
	parts := make([]string, 0)
	start := 0
	var quote byte
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0

	for i, r := range text {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch r {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}

		if r == separator && braceDepth == 0 && bracketDepth == 0 && parenDepth == 0 {
			parts = append(parts, strings.TrimSpace(text[start:i]))
			start = i + 1
		}
	}
	parts = append(parts, strings.TrimSpace(text[start:]))
	return parts
}

func splitTopLevelKeyword(text string, keyword string) []string {
	parts := make([]string, 0)
	start := 0
	var quote byte
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0

	for i := 0; i < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}

		if braceDepth != 0 || bracketDepth != 0 || parenDepth != 0 {
			continue
		}
		if strings.HasPrefix(text[i:], keyword) {
			parts = append(parts, strings.TrimSpace(text[start:i]))
			start = i + len(keyword)
			i += len(keyword) - 1
		}
	}

	parts = append(parts, strings.TrimSpace(text[start:]))
	return parts
}

func findTopLevelRune(text string, target rune) int {
	var quote byte
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0
	for i, r := range text {
		if scanQueryString(text, i, &quote) {
			continue
		}
		if braceDepth == 0 && bracketDepth == 0 && parenDepth == 0 && r == target {
			return i
		}
		switch r {
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		}
	}
	return -1
}

func findMatchingBrace(text string, start int, open byte, close byte) int {
	depth := 0
	var quote byte
	for i := start; i < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case open:
			depth++
		case close:
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

const escapedQueryBacktick = 0xff

func validateQueryQuotes(text string) error {
	if !utf8.ValidString(text) {
		return errors.New("query contains invalid UTF-8")
	}
	var quote byte
	for index := 0; index < len(text); index++ {
		scanQueryString(text, index, &quote)
		if quote == escapedQueryBacktick {
			continue
		}
	}
	if quote == '`' || quote == escapedQueryBacktick {
		return fmt.Errorf("unterminated identifier in query")
	}
	return nil
}

func scanQueryString(text string, index int, quote *byte) bool {
	char := text[index]
	if *quote == escapedQueryBacktick {
		*quote = '`'
		return true
	}
	if *quote == 0 {
		if char == '`' {
			*quote = char
			return true
		}
		if (char == '\'' || char == '"') && !isEscaped(text, index) {
			*quote = char
			return true
		}
		return false
	}
	if *quote == '`' {
		if char == '`' {
			if index+1 < len(text) && text[index+1] == '`' {
				*quote = escapedQueryBacktick
				return true
			}
			*quote = 0
		}
		return true
	}
	if char == *quote && !isEscaped(text, index) {
		*quote = 0
	}
	return true
}
