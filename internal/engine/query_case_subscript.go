package engine

import (
	"errors"
	"fmt"
	"strings"

	"github.com/mrchypark/latticedb-go/internal/store"
)

type caseWhenClause struct {
	Cond wherePredicate
	Val  valueExpr
	Then valueExpr
}

type caseExpr struct {
	Subject valueExpr
	Whens   []caseWhenClause
	Else    valueExpr
}

func (expr caseExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if budget != nil {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
	}
	if expr.Subject != nil {
		subject, err := evalQueryExpr(expr.Subject, row, params, budget)
		if err != nil {
			return nil, err
		}
		if !isQueryNull(subject) {
			for _, branch := range expr.Whens {
				val, err := evalQueryExpr(branch.Val, row, params, budget)
				if err != nil {
					return nil, err
				}
				if isQueryNull(val) {
					continue
				}
				match, err := queryValuesEqualWithBudget(subject, val, budget)
				if err != nil {
					return nil, err
				}
				if match {
					return evalQueryExpr(branch.Then, row, params, budget)
				}
			}
		}
	} else {
		for _, branch := range expr.Whens {
			truth, err := branch.Cond.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if truth == predicateTrue {
				return evalQueryExpr(branch.Then, row, params, budget)
			}
		}
	}
	if expr.Else != nil {
		return evalQueryExpr(expr.Else, row, params, budget)
	}
	return nil, nil
}

func isWordBoundaryChar(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

func matchKeywordAt(text string, pos int, keyword string) bool {
	if pos < 0 || pos+len(keyword) > len(text) {
		return false
	}
	if text[pos:pos+len(keyword)] != keyword {
		return false
	}
	if pos > 0 && isWordBoundaryChar(text[pos-1]) {
		return false
	}
	if pos+len(keyword) < len(text) && isWordBoundaryChar(text[pos+len(keyword)]) {
		return false
	}
	return true
}

func findCaseEnd(text string, start int) int {
	if !matchKeywordAt(text, start, "CASE") {
		return -1
	}
	var quote byte
	braceDepth := 0
	caseDepth := 0
	for i := start; i < len(text); i++ {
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
		} else if matchKeywordAt(text, i, "END") {
			caseDepth--
			if caseDepth == 0 {
				return i + 3
			}
			i += 2
		}
	}
	return -1
}

func parseCaseExpr(text string) (valueExpr, bool, error) {
	text = strings.TrimSpace(text)
	if !matchKeywordAt(text, 0, "CASE") {
		return nil, false, nil
	}
	endPos := findCaseEnd(text, 0)
	if endPos < 0 {
		return nil, true, errors.New("unterminated CASE expression")
	}
	if endPos != len(text) {
		return nil, false, nil
	}
	body := strings.TrimSpace(text[len("CASE") : len(text)-len("END")])
	if body == "" {
		return nil, true, errors.New("CASE expression must contain WHEN ... THEN ...")
	}

	type kwToken struct {
		kw  string
		pos int
	}
	var tokens []kwToken
	var quote byte
	braceDepth := 0
	caseDepth := 0
	for i := 0; i < len(body); i++ {
		if scanQueryString(body, i, &quote) {
			continue
		}
		switch body[i] {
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
		if matchKeywordAt(body, i, "CASE") {
			caseDepth++
			i += 3
			continue
		}
		if matchKeywordAt(body, i, "END") {
			if caseDepth > 0 {
				caseDepth--
			}
			i += 2
			continue
		}
		if caseDepth != 0 {
			continue
		}
		for _, kw := range []string{"WHEN", "THEN", "ELSE"} {
			if matchKeywordAt(body, i, kw) {
				tokens = append(tokens, kwToken{kw: kw, pos: i})
				i += len(kw) - 1
				break
			}
		}
	}

	if len(tokens) == 0 || tokens[0].kw != "WHEN" {
		// Check if there's an ELSE before WHEN or no WHEN at all
		firstWhen := -1
		for idx, tok := range tokens {
			if tok.kw == "WHEN" {
				firstWhen = idx
				break
			}
		}
		if firstWhen < 0 {
			return nil, true, errors.New("CASE expression requires at least one WHEN clause")
		}
		if firstWhen > 0 {
			return nil, true, errors.New("invalid CASE clause order")
		}
	}

	expr := caseExpr{}
	subjectText := strings.TrimSpace(body[:tokens[0].pos])
	if subjectText != "" {
		subj, err := parseValueExpr(subjectText)
		if err != nil {
			return nil, true, err
		}
		expr.Subject = subj
	}

	i := 0
	for i < len(tokens) && tokens[i].kw == "WHEN" {
		if i+1 >= len(tokens) || tokens[i+1].kw != "THEN" {
			return nil, true, errors.New("CASE WHEN must be followed by THEN")
		}
		condStart := tokens[i].pos + len("WHEN")
		condText := strings.TrimSpace(body[condStart:tokens[i+1].pos])
		if condText == "" {
			return nil, true, errors.New("CASE WHEN condition must be non-empty")
		}
		thenStart := tokens[i+1].pos + len("THEN")
		thenEnd := len(body)
		if i+2 < len(tokens) {
			thenEnd = tokens[i+2].pos
		}
		thenText := strings.TrimSpace(body[thenStart:thenEnd])
		if thenText == "" {
			return nil, true, errors.New("CASE THEN expression must be non-empty")
		}
		thenExpr, err := parseValueExpr(thenText)
		if err != nil {
			return nil, true, err
		}
		clause := caseWhenClause{Then: thenExpr}
		if expr.Subject != nil {
			valExpr, err := parseValueExpr(condText)
			if err != nil {
				return nil, true, err
			}
			clause.Val = valExpr
		} else {
			pred, err := parseWherePredicate(condText)
			if err != nil {
				return nil, true, err
			}
			clause.Cond = pred
		}
		expr.Whens = append(expr.Whens, clause)
		i += 2
	}

	if i < len(tokens) {
		if tokens[i].kw != "ELSE" || i+1 != len(tokens) {
			return nil, true, errors.New("invalid CASE ELSE clause")
		}
		elseText := strings.TrimSpace(body[tokens[i].pos+len("ELSE"):])
		if elseText == "" {
			return nil, true, errors.New("CASE ELSE expression must be non-empty")
		}
		elseExpr, err := parseValueExpr(elseText)
		if err != nil {
			return nil, true, err
		}
		expr.Else = elseExpr
	}
	return expr, true, nil
}

type subscriptExpr struct {
	Target  valueExpr
	IsSlice bool
	Index   valueExpr
	Start   valueExpr
	End     valueExpr
}

func findMatchingBracketBackward(text string, closePos int) int {
	var quote byte
	depth := 0
	for i := closePos; i >= 0; i-- {
		ch := text[i]
		if quote != 0 {
			if ch == quote {
				// Check for preceding odd number of backslashes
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
			if depth == 0 && ch == '[' {
				return i
			}
		}
	}
	return -1
}

func splitTopLevelRange(text string) (string, string, bool) {
	var quote byte
	depth := 0
	for i := 0; i+1 < len(text); i++ {
		if scanQueryString(text, i, &quote) {
			continue
		}
		switch text[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && text[i] == '.' && text[i+1] == '.' {
			return strings.TrimSpace(text[:i]), strings.TrimSpace(text[i+2:]), true
		}
	}
	return "", "", false
}

func parseSubscriptExpr(text string) (valueExpr, bool, error) {
	text = strings.TrimSpace(text)
	if !strings.HasSuffix(text, "]") {
		return nil, false, nil
	}
	openPos := findMatchingBracketBackward(text, len(text)-1)
	if openPos <= 0 {
		return nil, false, nil
	}
	baseText := strings.TrimSpace(text[:openPos])
	if baseText == "" {
		return nil, false, nil
	}
	baseExpr, err := parseValueExpr(baseText)
	if err != nil {
		return nil, true, err
	}
	subText := strings.TrimSpace(text[openPos+1 : len(text)-1])
	if subText == "" {
		return nil, true, errors.New("subscript expression must be non-empty")
	}
	if startText, endText, isSlice := splitTopLevelRange(subText); isSlice {
		expr := subscriptExpr{Target: baseExpr, IsSlice: true}
		if startText != "" {
			startExpr, err := parseValueExpr(startText)
			if err != nil {
				return nil, true, err
			}
			expr.Start = startExpr
		}
		if endText != "" {
			endExpr, err := parseValueExpr(endText)
			if err != nil {
				return nil, true, err
			}
			expr.End = endExpr
		}
		return expr, true, nil
	}
	idxExpr, err := parseValueExpr(subText)
	if err != nil {
		return nil, true, err
	}
	return subscriptExpr{Target: baseExpr, Index: idxExpr}, true, nil
}

func normalizeSliceBound(val int64, length int) int {
	if val < 0 {
		val += int64(length)
	}
	if val < 0 {
		return 0
	}
	if val > int64(length) {
		return length
	}
	return int(val)
}

func (expr subscriptExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	if budget != nil {
		if err := budget.check(1, 0); err != nil {
			return nil, err
		}
	}
	target, err := evalQueryExpr(expr.Target, row, params, budget)
	if err != nil || isQueryNull(target) {
		return nil, err
	}
	if expr.IsSlice {
		var length int
		var listVal []any
		var strVal string
		isStr := false
		switch v := target.(type) {
		case []any:
			listVal = v
			length = len(v)
		case string:
			strVal = v
			length = len(v)
			isStr = true
		default:
			return nil, fmt.Errorf("slice requires list or string, got %s", valueKind(target))
		}
		startIdx := 0
		if expr.Start != nil {
			sv, err := evalQueryExpr(expr.Start, row, params, budget)
			if err != nil || isQueryNull(sv) {
				return nil, err
			}
			si, ok := normalizeInt64(sv)
			if !ok {
				return nil, fmt.Errorf("slice bound requires integer, got %s", valueKind(sv))
			}
			startIdx = normalizeSliceBound(si, length)
		}
		endIdx := length
		if expr.End != nil {
			ev, err := evalQueryExpr(expr.End, row, params, budget)
			if err != nil || isQueryNull(ev) {
				return nil, err
			}
			ei, ok := normalizeInt64(ev)
			if !ok {
				return nil, fmt.Errorf("slice bound requires integer, got %s", valueKind(ev))
			}
			endIdx = normalizeSliceBound(ei, length)
		}
		if startIdx >= endIdx {
			if isStr {
				return "", nil
			}
			return []any{}, nil
		}
		if isStr {
			out := strVal[startIdx:endIdx]
			if err := reserveExpression(budget, uint64(len(out))); err != nil {
				return nil, err
			}
			return out, nil
		}
		out := make([]any, endIdx-startIdx)
		for i := startIdx; i < endIdx; i++ {
			out[i-startIdx] = store.CloneValue(listVal[i])
		}
		if err := reserveExpression(budget, queryValueBytes(out)); err != nil {
			return nil, err
		}
		return out, nil
	}

	idxVal, err := evalQueryExpr(expr.Index, row, params, budget)
	if err != nil || isQueryNull(idxVal) {
		return nil, err
	}
	switch v := target.(type) {
	case []any:
		idx, ok := normalizeInt64(idxVal)
		if !ok {
			return nil, fmt.Errorf("list index requires integer, got %s", valueKind(idxVal))
		}
		if idx < 0 {
			idx += int64(len(v))
		}
		if idx < 0 || idx >= int64(len(v)) {
			return nil, nil
		}
		val := store.CloneValue(v[idx])
		if err := reserveExpression(budget, queryValueBytes(val)); err != nil {
			return nil, err
		}
		return val, nil
	case map[string]any:
		key, ok := idxVal.(string)
		if !ok {
			return nil, fmt.Errorf("map key requires string, got %s", valueKind(idxVal))
		}
		val, exists := v[key]
		if !exists {
			return nil, nil
		}
		cloned := store.CloneValue(val)
		if err := reserveExpression(budget, queryValueBytes(cloned)); err != nil {
			return nil, err
		}
		return cloned, nil
	case boundValue:
		key, ok := idxVal.(string)
		if !ok {
			return nil, fmt.Errorf("property key requires string, got %s", valueKind(idxVal))
		}
		val, exists := propertyFromBinding(v, key)
		if !exists {
			return nil, nil
		}
		cloned := store.CloneValue(val)
		if err := reserveExpression(budget, queryValueBytes(cloned)); err != nil {
			return nil, err
		}
		return cloned, nil
	default:
		return nil, fmt.Errorf("subscript requires list, map, or entity, got %s", valueKind(target))
	}
}
