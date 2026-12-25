package engine

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// callExpr evaluates a Cypher function call: name(arg, arg, ...).
//
// Semantics mirror the upstream Zig evaluator (src/query/expression.zig,
// evaluateFunction): argument counts are checked before any argument is
// evaluated, NULL arguments return NULL wherever the original does, and a
// value of the wrong type is an error rather than NULL.
type callExpr struct {
	Name string
	Args []valueExpr
}

func (expr callExpr) eval(row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	switch expr.Name {
	case "id":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		binding, ok := args[0].(boundValue)
		if !ok {
			return nil, expr.typeError("a node or edge", args[0])
		}
		if value, ok := bindingID(binding); ok {
			return value, nil
		}
		return nil, nil

	case "rrf":
		// Reciprocal Rank Fusion: rrf(rank1, rank2, ...) with k=60.0; nil contributes 0.0.
		if len(expr.Args) == 0 {
			return nil, fmt.Errorf("rrf requires at least 1 argument")
		}
		var score float64
		for _, arg := range expr.Args {
			value, err := arg.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if value == nil {
				continue
			}
			var rank float64
			switch v := value.(type) {
			case int64:
				rank = float64(v)
			case float64:
				rank = v
			default:
				return nil, expr.typeError("a number or null", value)
			}
			if rank > 0 {
				score += 1.0 / (60.0 + rank)
			}
		}
		return score, nil

	case "coalesce":
		// Unrestricted arity upstream, and later arguments stay unevaluated.
		for _, arg := range expr.Args {
			value, err := arg.eval(row, params, budget)
			if err != nil {
				return nil, err
			}
			if value != nil {
				return value, nil
			}
		}
		return nil, nil

	case "labels":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		node, ok := nodeBinding(args[0])
		if !ok {
			return nil, expr.typeError("a node", args[0])
		}
		if err := reserveExpression(budget, uint64(len(node.Labels))*16); err != nil {
			return nil, err
		}
		labels := make([]any, 0, len(node.Labels))
		for _, label := range node.Labels {
			labels = append(labels, label)
		}
		return labels, nil

	case "type":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		edge, ok := edgeBinding(args[0])
		if !ok {
			return nil, expr.typeError("an edge", args[0])
		}
		return edge.Type, nil

	case "properties":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		if node, ok := nodeBinding(args[0]); ok {
			if err := reserveExpression(budget, queryStoredPropertyBytes(node.Properties)); err != nil {
				return nil, err
			}
			return node.Properties.CloneMap(), nil
		}
		if edge, ok := edgeBinding(args[0]); ok {
			if err := reserveExpression(budget, queryStoredPropertyBytes(edge.Properties)); err != nil {
				return nil, err
			}
			return edge.Properties.CloneMap(), nil
		}
		return nil, expr.typeError("a node or edge", args[0])

	case "size":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case string:
			return int64(len(value)), nil
		case []byte:
			return int64(len(value)), nil
		case []any:
			return int64(len(value)), nil
		default:
			// Upstream rejects NULL, maps, and vectors here.
			return nil, expr.typeError("a string, bytes, or list", args[0])
		}

	case "head":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		list, ok, err := expr.listArg(args[0])
		if err != nil || !ok {
			return nil, err
		}
		if len(list) == 0 {
			return nil, nil
		}
		return list[0], nil

	case "last":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		list, ok, err := expr.listArg(args[0])
		if err != nil || !ok {
			return nil, err
		}
		if len(list) == 0 {
			return nil, nil
		}
		return list[len(list)-1], nil

	case "tail":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		list, ok, err := expr.listArg(args[0])
		if err != nil || !ok {
			return nil, err
		}
		if len(list) > 1 {
			return list[1:], nil
		}
		return []any{}, nil

	case "range":
		args, err := expr.evalArgs(2, 3, row, params, budget)
		if err != nil {
			return nil, err
		}
		start, ok := queryInt(args[0])
		if !ok {
			return nil, expr.typeError("an integer start", args[0])
		}
		end, ok := queryInt(args[1])
		if !ok {
			return nil, expr.typeError("an integer end", args[1])
		}
		step := int64(1)
		if len(args) == 3 {
			step, ok = queryInt(args[2])
			if !ok {
				return nil, expr.typeError("an integer step", args[2])
			}
			if step == 0 {
				return nil, fmt.Errorf("range step must be non-zero")
			}
		}
		// Both ends are inclusive upstream. The overflow guard keeps a huge
		// start or step from wrapping into an endless loop; upstream panics.
		items := make([]any, 0)
		if step > 0 {
			for i := start; i <= end; i += step {
				if budget != nil {
					if err := budget.check(1, 0); err != nil {
						return nil, err
					}
				}
				if err := reserveExpression(budget, 16); err != nil {
					return nil, err
				}
				items = append(items, i)
				if i > math.MaxInt64-step {
					break
				}
			}
		} else {
			for i := start; i >= end; i += step {
				if budget != nil {
					if err := budget.check(1, 0); err != nil {
						return nil, err
					}
				}
				if err := reserveExpression(budget, 16); err != nil {
					return nil, err
				}
				items = append(items, i)
				if i < math.MinInt64-step {
					break
				}
			}
		}
		return items, nil

	case "split":
		args, err := expr.evalArgs(2, 2, row, params, budget)
		if err != nil {
			return nil, err
		}
		text, ok := args[0].(string)
		if !ok {
			if args[0] == nil {
				return nil, nil
			}
			return nil, expr.typeError("a string", args[0])
		}
		delimiter, ok := args[1].(string)
		if !ok {
			return nil, expr.typeError("a string for the delimiter argument", args[1])
		}
		if delimiter == "" {
			// Upstream splits an empty delimiter into individual bytes.
			if err := reserveExpression(budget, uint64(len(text))*16); err != nil {
				return nil, err
			}
			parts := make([]any, 0, len(text))
			for i := range len(text) {
				if budget != nil && i%queryOrderComparisonChunk == 0 {
					if err := budget.check(uint64((min(queryOrderComparisonChunk, len(text)-i)+63)/64), 0); err != nil {
						return nil, err
					}
				}
				parts = append(parts, text[i:i+1])
			}
			return parts, nil
		}
		count := 1
		if err := visitQueryStringMatches(text, delimiter, budget, func(int) (bool, error) { count++; return true, nil }); err != nil {
			return nil, err
		}
		if err := reserveExpression(budget, uint64(count)*16); err != nil {
			return nil, err
		}
		values := make([]any, 0, count)
		start := 0
		if err := visitQueryStringMatches(text, delimiter, budget, func(index int) (bool, error) {
			values = append(values, text[start:index])
			start = index + len(delimiter)
			return true, nil
		}); err != nil {
			return nil, err
		}
		values = append(values, text[start:])
		return values, nil

	case "replace":
		args, err := expr.evalArgs(3, 3, row, params, budget)
		if err != nil {
			return nil, err
		}
		text, ok := args[0].(string)
		if !ok {
			if args[0] == nil {
				return nil, nil
			}
			return nil, expr.typeError("a string", args[0])
		}
		search, ok := args[1].(string)
		if !ok {
			return nil, expr.typeError("a string for the search argument", args[1])
		}
		replacement, ok := args[2].(string)
		if !ok {
			return nil, expr.typeError("a string for the replacement argument", args[2])
		}
		if search == "" {
			return text, nil
		}
		size := uint64(len(text))
		var count uint64
		if err := visitQueryStringMatches(text, search, budget, func(int) (bool, error) { count++; return true, nil }); err != nil {
			return nil, err
		}
		if len(replacement) > len(search) {
			growth := uint64(len(replacement) - len(search))
			if count > (^uint64(0)-size)/growth {
				return nil, ErrResourceLimit
			}
			size += count * growth
		}
		if err := reserveExpression(budget, size); err != nil {
			return nil, err
		}
		var output strings.Builder
		output.Grow(int(size))
		outputScan := queryStringScan{budget: budget}
		start := 0
		if err := visitQueryStringMatches(text, search, budget, func(index int) (bool, error) {
			if err := writeQueryString(&output, text[start:index], &outputScan); err != nil {
				return false, err
			}
			if err := writeQueryString(&output, replacement, &outputScan); err != nil {
				return false, err
			}
			start = index + len(search)
			return true, nil
		}); err != nil {
			return nil, err
		}
		if err := writeQueryString(&output, text[start:], &outputScan); err != nil {
			return nil, err
		}
		return output.String(), nil

	case "substring":
		args, err := expr.evalArgs(2, 3, row, params, budget)
		if err != nil {
			return nil, err
		}
		text, ok := args[0].(string)
		if !ok {
			if args[0] == nil {
				return nil, nil
			}
			return nil, expr.typeError("a string", args[0])
		}
		start, ok := queryInt(args[1])
		if !ok {
			return nil, expr.typeError("an integer start", args[1])
		}
		if start < 0 {
			start = 0
		}
		if start > int64(len(text)) {
			start = int64(len(text))
		}
		if len(args) == 2 {
			return text[start:], nil
		}
		length, ok := queryInt(args[2])
		if !ok {
			return nil, expr.typeError("an integer length", args[2])
		}
		if length < 0 {
			length = 0
		}
		if length > int64(len(text))-start {
			length = int64(len(text)) - start
		}
		return text[start : start+length], nil

	case "trim":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		text, ok := args[0].(string)
		if !ok {
			if args[0] == nil {
				return nil, nil
			}
			return nil, expr.typeError("a string", args[0])
		}
		// Upstream trims exactly these four characters, not unicode space.
		return trimQueryString(text, budget)

	case "toLower":
		return expr.evalCaseString(false, row, params, budget)

	case "toUpper":
		return expr.evalCaseString(true, row, params, budget)

	case "toInteger":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case int64:
			return value, nil
		case int:
			return int64(value), nil
		case float64:
			truncated, ok := queryInt(value)
			if !ok {
				return nil, nil
			}
			return truncated, nil
		case string:
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, nil
			}
			return parsed, nil
		default:
			// Upstream returns NULL for anything else, including booleans.
			return nil, nil
		}

	case "toFloat":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case float64:
			return value, nil
		case int64:
			return float64(value), nil
		case int:
			return float64(value), nil
		case string:
			parsed, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return nil, nil
			}
			return parsed, nil
		default:
			return nil, nil
		}

	case "toString":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case string:
			return value, nil
		case int64:
			return strconv.FormatInt(value, 10), nil
		case int:
			return strconv.Itoa(value), nil
		case float64:
			return formatQueryFloat(value), nil
		case bool:
			if value {
				return "true", nil
			}
			return "false", nil
		case nil:
			// Upstream renders the NULL literal as the string "null".
			return "null", nil
		default:
			return nil, nil
		}

	case "abs":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case int64:
			if value == math.MinInt64 {
				return nil, fmt.Errorf("integer arithmetic overflow")
			}
			if value < 0 {
				return -value, nil
			}
			return value, nil
		case int:
			if int64(value) == math.MinInt64 {
				return nil, fmt.Errorf("integer arithmetic overflow")
			}
			if value < 0 {
				return -int64(value), nil
			}
			return int64(value), nil
		case float64:
			return math.Abs(value), nil
		default:
			return nil, expr.typeError("an integer or float", args[0])
		}

	case "keys":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		var propsMap map[string]any
		if node, ok := nodeBinding(args[0]); ok {
			if err := reserveExpression(budget, queryStoredPropertyBytes(node.Properties)); err != nil {
				return nil, err
			}
			propsMap = node.Properties.CloneMap()
		} else if edge, ok := edgeBinding(args[0]); ok {
			if err := reserveExpression(budget, queryStoredPropertyBytes(edge.Properties)); err != nil {
				return nil, err
			}
			propsMap = edge.Properties.CloneMap()
		} else if bv, ok := args[0].(boundValue); ok && bv.HasValue {
			if bv.Value == nil {
				return nil, nil
			}
			m, ok := bv.Value.(map[string]any)
			if !ok {
				return nil, expr.typeError("a node, relationship, or map", bv.Value)
			}
			propsMap = m
		} else if m, ok := args[0].(map[string]any); ok {
			propsMap = m
		} else {
			return nil, expr.typeError("a node, relationship, or map", args[0])
		}
		rawKeys := make([]string, 0, len(propsMap))
		for k := range propsMap {
			rawKeys = append(rawKeys, k)
		}
		sort.Strings(rawKeys)
		out := make([]any, len(rawKeys))
		for i, k := range rawKeys {
			out[i] = k
		}
		if err := reserveExpression(budget, queryValueBytes(out)); err != nil {
			return nil, err
		}
		return out, nil

	case "lTrim", "rTrim":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		text, ok := args[0].(string)
		if !ok {
			return nil, expr.typeError("a string", args[0])
		}
		if budget != nil {
			if err := budget.check(uint64((len(text)+63)/64), 0); err != nil {
				return nil, err
			}
		}
		var trimmed string
		if expr.Name == "lTrim" {
			trimmed = strings.TrimLeft(text, " \t\n\r")
		} else {
			trimmed = strings.TrimRight(text, " \t\n\r")
		}
		if err := reserveExpression(budget, uint64(len(trimmed))); err != nil {
			return nil, err
		}
		return trimmed, nil

	case "left", "right":
		args, err := expr.evalArgs(2, 2, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		text, ok := args[0].(string)
		if !ok {
			return nil, expr.typeError("a string", args[0])
		}
		length, ok := queryInt(args[1])
		if !ok {
			return nil, expr.typeError("an integer length", args[1])
		}
		if length < 0 {
			return nil, fmt.Errorf("%s() length must be non-negative", expr.Name)
		}
		if int(length) > len(text) {
			length = int64(len(text))
		}
		var out string
		if expr.Name == "left" {
			out = text[:length]
		} else {
			out = text[len(text)-int(length):]
		}
		if err := reserveExpression(budget, uint64(len(out))); err != nil {
			return nil, err
		}
		return out, nil

	case "reverse":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		switch target := args[0].(type) {
		case string:
			if budget != nil {
				if err := budget.check(uint64((len(target)+63)/64), len(target)); err != nil {
					return nil, err
				}
			}
			runes := []rune(target)
			for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
				runes[i], runes[j] = runes[j], runes[i]
			}
			return string(runes), nil
		case []any:
			out := make([]any, len(target))
			for i := range target {
				out[i] = store.CloneValue(target[len(target)-1-i])
			}
			if err := reserveExpression(budget, queryValueBytes(out)); err != nil {
				return nil, err
			}
			return out, nil
		default:
			return nil, expr.typeError("a string or list", args[0])
		}

	case "toBoolean":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		switch value := args[0].(type) {
		case nil:
			return nil, nil
		case bool:
			return value, nil
		case string:
			trimmed := strings.TrimSpace(value)
			if strings.EqualFold(trimmed, "true") {
				return true, nil
			}
			if strings.EqualFold(trimmed, "false") {
				return false, nil
			}
			return nil, nil
		default:
			return nil, expr.typeError("a boolean or string", args[0])
		}

	case "ceil":
		return expr.evalFloatMath(math.Ceil, false, row, params, budget)
	case "floor":
		return expr.evalFloatMath(math.Floor, false, row, params, budget)
	case "round":
		return expr.evalFloatMath(math.Round, false, row, params, budget)
	case "sqrt":
		return expr.evalFloatMath(math.Sqrt, true, row, params, budget)
	case "log":
		return expr.evalFloatMath(math.Log, true, row, params, budget)
	case "log10":
		return expr.evalFloatMath(math.Log10, true, row, params, budget)
	case "exp":
		return expr.evalFloatMath(math.Exp, false, row, params, budget)

	case "sign":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		switch value := args[0].(type) {
		case int64:
			if value < 0 {
				return int64(-1), nil
			}
			if value > 0 {
				return int64(1), nil
			}
			return int64(0), nil
		case int:
			if value < 0 {
				return int64(-1), nil
			}
			if value > 0 {
				return int64(1), nil
			}
			return int64(0), nil
		case float64:
			if math.IsNaN(value) {
				return nil, fmt.Errorf("sign() requires a finite number")
			}
			if value < 0 {
				return int64(-1), nil
			}
			if value > 0 {
				return int64(1), nil
			}
			return int64(0), nil
		default:
			return nil, expr.typeError("an integer or float", args[0])
		}

	case "nodes":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		pv, ok := args[0].(pathValue)
		if !ok {
			return nil, expr.typeError("a path", args[0])
		}
		out := make([]any, len(pv.Nodes))
		for i, n := range pv.Nodes {
			out[i] = n
		}
		if err := reserveExpression(budget, queryValueBytes(out)); err != nil {
			return nil, err
		}
		return out, nil

	case "relationships":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		pv, ok := args[0].(pathValue)
		if !ok {
			return nil, expr.typeError("a path", args[0])
		}
		out := make([]any, len(pv.Edges))
		for i, e := range pv.Edges {
			out[i] = e
		}
		if err := reserveExpression(budget, queryValueBytes(out)); err != nil {
			return nil, err
		}
		return out, nil

	case "length":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		switch v := args[0].(type) {
		case pathValue:
			return int64(len(v.Edges)), nil
		case []any:
			return int64(len(v)), nil
		case string:
			return int64(utf8.RuneCountInString(v)), nil
		default:
			return nil, expr.typeError("a path, list, or string", args[0])
		}

	case "startNode", "endNode":
		args, err := expr.evalArgs(1, 1, row, params, budget)
		if err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		edge, ok := edgeBinding(args[0])
		if !ok {
			return nil, expr.typeError("a relationship", args[0])
		}
		nodeID := edge.SourceID
		if expr.Name == "endNode" {
			nodeID = edge.TargetID
		}
		if budget == nil || budget.activeTx == nil {
			return nil, fmt.Errorf("%s() requires active transaction", expr.Name)
		}
		node, err := budget.readNode(budget.activeTx.graph, nodeID)
		if err != nil {
			return nil, err
		}
		if node == nil {
			return nil, nil
		}
		return boundValue{Node: node, Bound: true}, nil
	}
	return nil, fmt.Errorf("unknown function %q", expr.Name)
}

func (expr callExpr) evalFloatMath(fn func(float64) float64, checkFinite bool, row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	args, err := expr.evalArgs(1, 1, row, params, budget)
	if err != nil {
		return nil, err
	}
	if args[0] == nil {
		return nil, nil
	}
	var num float64
	switch value := args[0].(type) {
	case int64:
		num = float64(value)
	case int:
		num = float64(value)
	case float64:
		num = value
	default:
		return nil, expr.typeError("an integer or float", args[0])
	}
	res := fn(num)
	if checkFinite && (math.IsNaN(res) || math.IsInf(res, 0)) {
		return nil, fmt.Errorf("%s() domain error", expr.Name)
	}
	return res, nil
}

// callArities is the accepted argument count for every built-in function. It
// mirrors the evalArgs bounds in eval so callers can reject bad calls while
// planning instead of after a row is produced.
var callArities = map[string][2]int{
	"id":         {1, 1},
	"labels":     {1, 1},
	"type":       {1, 1},
	"properties": {1, 1},
	"size":       {1, 1},
	"head":       {1, 1},
	"last":       {1, 1},
	"tail":       {1, 1},
	"range":      {2, 3},
	"split":      {2, 2},
	"replace":    {3, 3},
	"substring":  {2, 3},
	"trim":       {1, 1},
	"toLower":    {1, 1},
	"toUpper":    {1, 1},
	"toInteger":  {1, 1},
	"toFloat":    {1, 1},
	"toString":   {1, 1},
	"toBoolean":  {1, 1},
	"abs":        {1, 1},
	"ceil":       {1, 1},
	"floor":      {1, 1},
	"round":      {1, 1},
	"sign":       {1, 1},
	"sqrt":       {1, 1},
	"log":        {1, 1},
	"log10":      {1, 1},
	"exp":        {1, 1},
	"keys":       {1, 1},
	"lTrim":      {1, 1},
	"rTrim":      {1, 1},
	"left":       {2, 2},
	"right":      {2, 2},
	"reverse":       {1, 1},
	"nodes":         {1, 1},
	"relationships": {1, 1},
	"length":        {1, 1},
	"startNode":     {1, 1},
	"endNode":       {1, 1},
	"coalesce":      {0, math.MaxInt},
	"rrf":           {1, math.MaxInt},
}

// validateCallExpr rejects unknown functions and wrong argument counts while a
// query is parsed, and recurses into nested calls.
func validateCallExpr(call callExpr) error {
	arity, ok := callArities[call.Name]
	if !ok {
		return fmt.Errorf("unknown function %q", call.Name)
	}
	if len(call.Args) < arity[0] || len(call.Args) > arity[1] {
		if arity[0] == arity[1] {
			return fmt.Errorf("%s expects %d argument%s, got %d", call.Name, arity[0], plural(arity[0]), len(call.Args))
		}
		return fmt.Errorf("%s expects between %d and %d arguments, got %d", call.Name, arity[0], arity[1], len(call.Args))
	}
	for _, arg := range call.Args {
		nested, ok := arg.(callExpr)
		if !ok {
			continue
		}
		if err := validateCallExpr(nested); err != nil {
			return err
		}
	}
	return nil
}

// evalArgs checks that the call has between min and max arguments, then
// evaluates every argument in order and propagates the first error.
func (expr callExpr) evalArgs(min, max int, row queryRow, params map[string]any, budget *queryBudget) ([]any, error) {
	if len(expr.Args) < min || len(expr.Args) > max {
		if min == max {
			return nil, fmt.Errorf("%s expects %d argument%s, got %d", expr.Name, min, plural(min), len(expr.Args))
		}
		return nil, fmt.Errorf("%s expects between %d and %d arguments, got %d", expr.Name, min, max, len(expr.Args))
	}
	args := make([]any, len(expr.Args))
	for i, arg := range expr.Args {
		value, err := arg.eval(row, params, budget)
		if err != nil {
			return nil, err
		}
		args[i] = value
	}
	return args, nil
}

// listArg interprets one argument as a list. The bool reports whether the
// argument was a list at all; NULL is neither a list nor an error, so callers
// return NULL for it.
func (expr callExpr) listArg(value any) ([]any, bool, error) {
	if value == nil {
		return nil, false, nil
	}
	list, ok := value.([]any)
	if !ok {
		return nil, false, expr.typeError("a list", value)
	}
	return list, true, nil
}

// evalCaseString maps Unicode code points without locale-specific expansion.
func (expr callExpr) evalCaseString(upper bool, row queryRow, params map[string]any, budget *queryBudget) (any, error) {
	args, err := expr.evalArgs(1, 1, row, params, budget)
	if err != nil {
		return nil, err
	}
	text, ok := args[0].(string)
	if !ok {
		if args[0] == nil {
			return nil, nil
		}
		return nil, expr.typeError("a string", args[0])
	}
	mapCase := unicode.ToLower
	if upper {
		mapCase = unicode.ToUpper
	}
	var outputBytes uint64
	for offset := 0; offset < len(text); {
		end := min(offset+queryOrderComparisonChunk, len(text))
		if budget != nil {
			if err := budget.check(uint64((end-offset+63)/64), 0); err != nil {
				return nil, err
			}
		}
		for offset < end {
			char, size := utf8.DecodeRuneInString(text[offset:])
			if char == utf8.RuneError && size == 1 {
				return nil, fmt.Errorf("%s expects valid UTF-8", expr.Name)
			}
			outputBytes = saturatingAdd(outputBytes, uint64(utf8.RuneLen(mapCase(char))))
			offset += size
		}
	}
	if outputBytes > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("%w: case-mapped string is too large", ErrResourceLimit)
	}
	if err := reserveExpression(budget, saturatingMul(outputBytes, 2)); err != nil {
		return nil, err
	}
	var output strings.Builder
	output.Grow(int(outputBytes))
	for offset := 0; offset < len(text); {
		end := min(offset+queryOrderComparisonChunk, len(text))
		if budget != nil {
			if err := budget.check(uint64((end-offset+63)/64), 0); err != nil {
				return nil, err
			}
		}
		for offset < end {
			char, size := utf8.DecodeRuneInString(text[offset:])
			output.WriteRune(mapCase(char))
			offset += size
		}
	}
	return output.String(), nil
}

func (expr callExpr) typeError(want string, value any) error {
	return fmt.Errorf("%s expects %s, got %s", expr.Name, want, valueKind(value))
}

func plural(count int) string {
	if count == 1 {
		return ""
	}
	return "s"
}

// nodeBinding reports the node record behind a node binding.
func nodeBinding(value any) (*store.NodeRecord, bool) {
	binding, ok := value.(boundValue)
	if !ok || binding.Node == nil {
		return nil, false
	}
	return binding.Node, true
}

// edgeBinding reports the edge record behind an edge binding.
func edgeBinding(value any) (*store.EdgeRecord, bool) {
	binding, ok := value.(boundValue)
	if !ok || binding.Edge == nil {
		return nil, false
	}
	return binding.Edge, true
}

// queryInt converts a value the way upstream EvalResult.toInt does: integers
// pass through and floats truncate toward zero. Everything else, including
// strings and NULL, fails.
func queryInt(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case float64:
		// Out-of-range and NaN floats fail instead of panicking.
		if math.IsNaN(v) || v < math.MinInt64 || v >= math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

// formatQueryFloat matches the upstream "{d}" float formatting used by
// toString: shortest round-trip decimal form with lower-case nan and inf.
func formatQueryFloat(value float64) string {
	switch {
	case math.IsNaN(value):
		return "nan"
	case math.IsInf(value, 1):
		return "inf"
	case math.IsInf(value, -1):
		return "-inf"
	}
	return strconv.FormatFloat(value, 'f', -1, 64)
}

// valueKind names a value for error messages and follows the value model
// rather than Go type names.
func valueKind(value any) string {
	switch v := value.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case int64, int:
		return "integer"
	case float64:
		return "float"
	case string:
		return "string"
	case []byte:
		return "bytes"
	case []float32:
		return "vector"
	case []any:
		return "list"
	case map[string]any:
		return "map"
	case boundValue:
		switch {
		case v.Node != nil:
			return "node"
		case v.Edge != nil:
			return "edge"
		default:
			return "value"
		}
	default:
		return fmt.Sprintf("%T", value)
	}
}
