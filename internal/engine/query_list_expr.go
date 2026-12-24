package engine

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func prepareLocalBinding(row queryRow, name string) (queryRow, int) {
	child := row.clone()
	if slot, ok := child.index[name]; ok {
		return child, slot
	}
	newIndex := make(map[string]int, len(child.index)+1)
	for k, v := range child.index {
		newIndex[k] = v
	}
	slot := len(child.slots)
	newIndex[name] = slot
	child.index = newIndex
	child.slots = append(child.slots, boundValue{})
	return child, slot
}

func valueToBoundValue(item any) boundValue {
	if bv, ok := item.(boundValue); ok {
		return bv
	}
	return boundValue{Value: item, HasValue: true, Bound: true}
}

func findTopLevelKeywordPos(text string, keyword string) int {
	var quote byte
	braceDepth := 0
	caseDepth := 0
	for i := 0; i < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case '(', '[', '{':
			braceDepth++
		case ')', ']', '}':
			if braceDepth > 0 {
				braceDepth--
			}
		}
		if braceDepth != 0 {
			continue
		}
		if matchKeywordAt(text, i, "CASE") {
			caseDepth++
			i += 3
			continue
		}
		if matchKeywordAt(text, i, "END") {
			if caseDepth > 0 {
				caseDepth--
			}
			i += 2
			continue
		}
		if caseDepth != 0 {
			continue
		}
		if matchKeywordAt(text, i, keyword) {
			return i
		}
	}
	return -1
}

func findTopLevelPipe(text string) int {
	var quote byte
	braceDepth := 0
	caseDepth := 0
	for i := 0; i < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case '(', '[', '{':
			braceDepth++
		case ')', ']', '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case '|':
			if braceDepth == 0 && caseDepth == 0 {
				return i
			}
		}
		if braceDepth == 0 {
			if matchKeywordAt(text, i, "CASE") {
				caseDepth++
				i += 3
			} else if matchKeywordAt(text, i, "END") && caseDepth > 0 {
				caseDepth--
				i += 2
			}
		}
	}
	return -1
}

type listComprehensionExpr struct {
	Var      string
	ListExpr valueExpr
	Where    wherePredicate
	MapExpr  valueExpr
}

func parseListComprehension(text string) (valueExpr, bool, error) {
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "[") || findMatchingBrace(text, 0, '[', ']') != len(text)-1 {
		return nil, false, nil
	}
	body := strings.TrimSpace(text[1 : len(text)-1])
	inPos := findTopLevelKeywordPos(body, "IN")
	if inPos < 0 {
		return nil, false, nil
	}
	varText := strings.TrimSpace(body[:inPos])
	varName, err := parseQueryIdentifier(varText)
	if err != nil {
		return nil, true, fmt.Errorf("invalid list comprehension variable %q", varText)
	}
	rest := strings.TrimSpace(body[inPos+len("IN"):])
	if rest == "" {
		return nil, true, errors.New("list comprehension requires source list expression")
	}

	var mapExpr valueExpr
	if pipePos := findTopLevelPipe(rest); pipePos >= 0 {
		mapText := strings.TrimSpace(rest[pipePos+1:])
		if mapText == "" {
			return nil, true, errors.New("list comprehension map expression after '|' must be non-empty")
		}
		mapExpr, err = parseValueExpr(mapText)
		if err != nil {
			return nil, true, err
		}
		rest = strings.TrimSpace(rest[:pipePos])
	}

	var wherePred wherePredicate
	if wherePos := findTopLevelKeywordPos(rest, "WHERE"); wherePos >= 0 {
		whereText := strings.TrimSpace(rest[wherePos+len("WHERE"):])
		if whereText == "" {
			return nil, true, errors.New("list comprehension WHERE predicate must be non-empty")
		}
		wherePred, err = parseWherePredicate(whereText)
		if err != nil {
			return nil, true, err
		}
		rest = strings.TrimSpace(rest[:wherePos])
	}

	if rest == "" {
		return nil, true, errors.New("list comprehension requires source list expression")
	}
	listExpr, err := parseValueExpr(rest)
	if err != nil {
		return nil, true, err
	}
	if mapExpr == nil {
		mapExpr = variableExpr{Name: varName}
	}
	return listComprehensionExpr{
		Var:      varName,
		ListExpr: listExpr,
		Where:    wherePred,
		MapExpr:  mapExpr,
	}, true, nil
}

func (expr listComprehensionExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if budget != nil {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
	}
	listVal, err := evalQueryExpr(expr.ListExpr, row, params, budget)
	if err != nil || isQueryNull(listVal) {
		return nil, err
	}
	items, ok := listVal.([]any)
	if !ok {
		return nil, fmt.Errorf("list comprehension requires list, got %s", valueKind(listVal))
	}
	out := make([]any, 0, len(items))
	child, localSlot := prepareLocalBinding(row, expr.Var)
	for _, item := range items {
		if budget != nil {
			if err := budget.check(1, 0); err != nil {
				return nil, err
			}
		}
		bv := valueToBoundValue(item)
		bv.Bound = true
		child.slots[localSlot] = bv
		if expr.Where != nil {
			truth, err := expr.Where.eval(child, params, budget)
			if err != nil {
				return nil, err
			}
			if truth != predicateTrue {
				continue
			}
		}
		mapped, err := evalQueryExpr(expr.MapExpr, child, params, budget)
		if err != nil {
			return nil, err
		}
		cloned := store.CloneValue(mapped)
		if err := reserveExpression(budget, queryValueBytes(cloned)); err != nil {
			return nil, err
		}
		out = append(out, cloned)
	}
	return out, nil
}

type listPredicateKind string

const (
	listPredAny    listPredicateKind = "any"
	listPredAll    listPredicateKind = "all"
	listPredNone   listPredicateKind = "none"
	listPredSingle listPredicateKind = "single"
)

type listPredicateExpr struct {
	Kind     listPredicateKind
	Var      string
	ListExpr valueExpr
	Where    wherePredicate
}

type listPredicateWhere struct {
	Expr listPredicateExpr
}

func (pred listPredicateWhere) eval(row queryRow, params map[string]any, budget *queryBudget) (predicateTruth, error) {
	return pred.Expr.evalTruth(row, params, budget)
}

func parseListPredicateExpr(text string) (listPredicateExpr, bool, error) {
	text = strings.TrimSpace(text)
	var kind listPredicateKind
	var prefixLen int
	for _, candidate := range []struct {
		name string
		kind listPredicateKind
	}{
		{"any", listPredAny},
		{"all", listPredAll},
		{"none", listPredNone},
		{"single", listPredSingle},
	} {
		if strings.HasPrefix(text, candidate.name+"(") || strings.HasPrefix(text, candidate.name+" ") {
			kind = candidate.kind
			prefixLen = len(candidate.name)
			break
		}
	}
	if kind == "" {
		return listPredicateExpr{}, false, nil
	}
	afterName := strings.TrimSpace(text[prefixLen:])
	if !strings.HasPrefix(afterName, "(") || findMatchingBrace(afterName, 0, '(', ')') != len(afterName)-1 {
		return listPredicateExpr{}, false, nil
	}
	body := strings.TrimSpace(afterName[1 : len(afterName)-1])
	inPos := findTopLevelKeywordPos(body, "IN")
	if inPos < 0 {
		return listPredicateExpr{}, true, fmt.Errorf("%s() requires '<var> IN <list> WHERE <predicate>'", kind)
	}
	varText := strings.TrimSpace(body[:inPos])
	varName, err := parseQueryIdentifier(varText)
	if err != nil {
		return listPredicateExpr{}, true, fmt.Errorf("invalid %s() variable %q", kind, varText)
	}
	rest := strings.TrimSpace(body[inPos+len("IN"):])
	wherePos := findTopLevelKeywordPos(rest, "WHERE")
	if wherePos < 0 {
		return listPredicateExpr{}, true, fmt.Errorf("%s() requires WHERE predicate", kind)
	}
	listText := strings.TrimSpace(rest[:wherePos])
	whereText := strings.TrimSpace(rest[wherePos+len("WHERE"):])
	if listText == "" || whereText == "" {
		return listPredicateExpr{}, true, fmt.Errorf("%s() requires non-empty list and WHERE predicate", kind)
	}
	listExpr, err := parseValueExpr(listText)
	if err != nil {
		return listPredicateExpr{}, true, err
	}
	wherePred, err := parseWherePredicate(whereText)
	if err != nil {
		return listPredicateExpr{}, true, err
	}
	return listPredicateExpr{
		Kind:     kind,
		Var:      varName,
		ListExpr: listExpr,
		Where:    wherePred,
	}, true, nil
}

func (expr listPredicateExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	truth, err := expr.evalTruth(row, params, budget)
	if err != nil {
		return nil, err
	}
	switch truth {
	case predicateTrue:
		return true, nil
	case predicateFalse:
		return false, nil
	default:
		return nil, nil
	}
}

func (expr listPredicateExpr) evalTruth(row queryRow, params map[string]any, budget *queryBudget) (predicateTruth, error) {
	if budget != nil {
		if err := budget.check(1, 0); err != nil {
			return predicateUnknown, err
		}
	}
	listVal, err := evalQueryExpr(expr.ListExpr, row, params, budget)
	if err != nil {
		return predicateUnknown, err
	}
	if isQueryNull(listVal) {
		return predicateUnknown, nil
	}
	items, ok := listVal.([]any)
	if !ok {
		return predicateUnknown, fmt.Errorf("%s() requires list, got %s", expr.Kind, valueKind(listVal))
	}
	hasUnknown := false
	trueCount := 0
	child, localSlot := prepareLocalBinding(row, expr.Var)
	for _, item := range items {
		if budget != nil {
			if err := budget.check(1, 0); err != nil {
				return predicateUnknown, err
			}
		}
		bv := valueToBoundValue(item)
		bv.Bound = true
		child.slots[localSlot] = bv
		truth, err := expr.Where.eval(child, params, budget)
		if err != nil {
			return predicateUnknown, err
		}
		switch expr.Kind {
		case listPredAny:
			if truth == predicateTrue {
				return predicateTrue, nil
			}
			if truth == predicateUnknown {
				hasUnknown = true
			}
		case listPredAll:
			if truth == predicateFalse {
				return predicateFalse, nil
			}
			if truth == predicateUnknown {
				hasUnknown = true
			}
		case listPredNone:
			if truth == predicateTrue {
				return predicateFalse, nil
			}
			if truth == predicateUnknown {
				hasUnknown = true
			}
		case listPredSingle:
			if truth == predicateTrue {
				trueCount++
				if trueCount > 1 {
					return predicateFalse, nil
				}
			} else if truth == predicateUnknown {
				hasUnknown = true
			}
		}
	}
	if hasUnknown {
		return predicateUnknown, nil
	}
	switch expr.Kind {
	case listPredAny:
		return predicateFalse, nil
	case listPredAll, listPredNone:
		return predicateTrue, nil
	case listPredSingle:
		return predicateBool(trueCount == 1), nil
	}
	return predicateUnknown, nil
}

type mapProjectionItem struct {
	AllProps bool
	Key      string
	Expr     valueExpr
}

type mapProjectionExpr struct {
	Var   string
	Items []mapProjectionItem
}

func findMatchingBraceBackward(text string, closePos int) int {
	var quote byte
	depth := 0
	for i := closePos; i >= 0; i-- {
		ch := text[i]
		if quote != 0 {
			if ch == quote {
				slashes := 0
				for j := i - 1; j >= 0 && text[j] == '\\'; j-- {
					slashes++
				}
				if slashes%2 == 0 {
					quote = 0
				}
			}
			continue
		}
		if ch == '"' || ch == '\'' {
			quote = ch
			continue
		}
		switch ch {
		case ']', ')', '}':
			depth++
		case '[', '(', '{':
			depth--
			if depth == 0 && ch == '{' {
				return i
			}
		}
	}
	return -1
}

func parseMapProjectionExpr(text string) (valueExpr, bool, error) {
	text = strings.TrimSpace(text)
	if !strings.HasSuffix(text, "}") {
		return nil, false, nil
	}
	openPos := findMatchingBraceBackward(text, len(text)-1)
	if openPos <= 0 {
		return nil, false, nil
	}
	varText := strings.TrimSpace(text[:openPos])
	varName, err := parseQueryIdentifier(varText)
	if err != nil {
		return nil, false, nil
	}
	body := strings.TrimSpace(text[openPos+1 : len(text)-1])
	var items []mapProjectionItem
	if body != "" {
		for _, part := range splitTopLevel(body, ',') {
			part = strings.TrimSpace(part)
			if part == "" {
				return nil, true, fmt.Errorf("empty map projection item in %q", text)
			}
			if part == ".*" {
				items = append(items, mapProjectionItem{AllProps: true})
				continue
			}
			if strings.HasPrefix(part, ".") {
				propName, err := parseQueryIdentifier(strings.TrimSpace(part[1:]))
				if err != nil {
					return nil, true, fmt.Errorf("invalid map projection property %q", part)
				}
				items = append(items, mapProjectionItem{
					Key:  propName,
					Expr: propertyExpr{Var: varName, Property: propName},
				})
				continue
			}
			colonPos := findTopLevelRune(part, ':')
			if colonPos < 0 {
				return nil, true, fmt.Errorf("invalid map projection item %q", part)
			}
			keyText := strings.TrimSpace(part[:colonPos])
			keyName, err := parseQueryIdentifier(keyText)
			if err != nil {
				return nil, true, fmt.Errorf("invalid map projection key %q", keyText)
			}
			valText := strings.TrimSpace(part[colonPos+1:])
			valExpr, err := parseValueExpr(valText)
			if err != nil {
				return nil, true, err
			}
			items = append(items, mapProjectionItem{Key: keyName, Expr: valExpr})
		}
	}
	return mapProjectionExpr{Var: varName, Items: items}, true, nil
}

func (expr mapProjectionExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if budget != nil {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
	}
	binding, ok := row.get(expr.Var)
	if !ok {
		return nil, fmt.Errorf("unknown binding %q", expr.Var)
	}
	if isQueryNull(binding) {
		return nil, nil
	}
	out := make(map[string]any, len(expr.Items))
	for _, item := range expr.Items {
		if item.AllProps {
			var propsMap map[string]any
			alreadyCloned := false
			if binding.Node != nil {
				propsMap = binding.Node.Properties.CloneMap()
				alreadyCloned = true
			} else if binding.Edge != nil {
				propsMap = binding.Edge.Properties.CloneMap()
				alreadyCloned = true
			} else if binding.HasValue {
				if m, ok := binding.Value.(map[string]any); ok {
					propsMap = m
				}
			}
			for k, v := range propsMap {
				val := v
				if !alreadyCloned {
					val = store.CloneValue(v)
				}
				if err := reserveExpression(budget, uint64(len(k))+queryValueBytes(val)); err != nil {
					return nil, err
				}
				out[k] = val
			}
			continue
		}
		val, err := evalQueryExpr(item.Expr, row, params, budget)
		if err != nil {
			return nil, err
		}
		cloned := store.CloneValue(val)
		if err := reserveExpression(budget, uint64(len(item.Key))+queryValueBytes(cloned)); err != nil {
			return nil, err
		}
		out[item.Key] = cloned
	}
	return out, nil
}

const (
	maxCompiledRegexCache      = 256
	maxCompiledRegexPatternLen = 1024
)

var (
	compiledRegexMu    sync.RWMutex
	compiledRegexCache = make(map[string]*regexp.Regexp)
)

func compileAnchoredRegex(pattern string) (*regexp.Regexp, error) {
	if len(pattern) <= maxCompiledRegexPatternLen {
		compiledRegexMu.RLock()
		re, ok := compiledRegexCache[pattern]
		compiledRegexMu.RUnlock()
		if ok {
			return re, nil
		}
	}
	compiled, err := regexp.Compile("^(?:" + pattern + ")$")
	if err != nil {
		return nil, err
	}
	if len(pattern) <= maxCompiledRegexPatternLen {
		compiledRegexMu.Lock()
		if len(compiledRegexCache) >= maxCompiledRegexCache {
			clear(compiledRegexCache)
		}
		compiledRegexCache[strings.Clone(pattern)] = compiled
		compiledRegexMu.Unlock()
	}
	return compiled, nil
}

func evalWhereRegex(value any, expected any, budget *queryBudget) (predicateTruth, error) {
	if isQueryNull(value) || isQueryNull(expected) {
		return predicateUnknown, nil
	}
	actualText, actualOK := value.(string)
	patternText, patternOK := expected.(string)
	if !actualOK || !patternOK {
		return predicateUnknown, nil
	}
	if budget != nil {
		work := uint64((len(actualText)+len(patternText)+63)/64) + 1
		if err := budget.check(work, 0); err != nil {
			return predicateUnknown, err
		}
	}
	re, err := compileAnchoredRegex(patternText)
	if err != nil {
		return predicateUnknown, fmt.Errorf("invalid regular expression %q: %w", patternText, err)
	}
	return predicateBool(re.MatchString(actualText)), nil
}
