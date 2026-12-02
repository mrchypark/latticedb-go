package engine

import (
	"fmt"
	"strings"
)

type pathStep struct {
	LeftVar        string
	EdgeVar        string
	RightVar       string
	VariableLength bool
}

type pathBinding struct {
	Var      string
	NodeOnly string
	Steps    []pathStep
}

type pathValue struct {
	Nodes []boundValue
	Edges []boundValue
}

func splitTopLevelAssignment(text string) (string, string, bool) {
	var quote byte
	depth := 0
	for i := 0; i < len(text); i++ {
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
		case '=':
			if depth == 0 {
				return strings.TrimSpace(text[:i]), strings.TrimSpace(text[i+1:]), true
			}
		}
	}
	return "", "", false
}

func parseMatchPatternsWithPaths(text string, pathIndex *int) ([]matchPattern, []pathBinding, error) {
	parts := splitTopLevel(text, ',')
	patterns := make([]matchPattern, 0, len(parts))
	var pathBindings []pathBinding
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, nil, fmt.Errorf("empty MATCH pattern in %q", text)
		}
		var pathVar string
		if lhs, rhs, hasAssign := splitTopLevelAssignment(part); hasAssign {
			var err error
			pathVar, err = parseQueryIdentifier(lhs)
			if err != nil {
				return nil, nil, fmt.Errorf("invalid path variable %q", lhs)
			}
			part = rhs
			if part == "" {
				return nil, nil, fmt.Errorf("empty path pattern after %s =", pathVar)
			}
		}
		currentPathIndex := *pathIndex
		*pathIndex = *pathIndex + 1
		if findTopLevelToken(part, "-[") >= 0 || findTopLevelToken(part, "<-[") >= 0 {
			path, err := parsePathPattern(part, currentPathIndex)
			if err != nil {
				return nil, nil, err
			}
			if pathVar != "" {
				pb := pathBinding{Var: pathVar, Steps: make([]pathStep, 0, len(path))}
				for i, item := range path {
					if ep, ok := item.(edgePattern); ok {
						if ep.EdgeVar == "" {
							ep.EdgeVar = fmt.Sprintf("\x00edge%d-%d", currentPathIndex, i)
							path[i] = ep
						}
						pb.Steps = append(pb.Steps, pathStep{
							LeftVar:        ep.Left.Var,
							EdgeVar:        ep.EdgeVar,
							RightVar:       ep.Right.Var,
							VariableLength: ep.VariableLength,
						})
					}
				}
				pathBindings = append(pathBindings, pb)
			}
			patterns = append(patterns, path...)
			continue
		}
		pattern, err := parseNodePattern(part)
		if err != nil {
			return nil, nil, err
		}
		if pattern.Var == "" && (len(pattern.PropertyExprs) != 0 || pathVar != "") {
			pattern.Var = fmt.Sprintf("\x00node%d", currentPathIndex)
		}
		patterns = append(patterns, pattern)
		if pathVar != "" {
			pathBindings = append(pathBindings, pathBinding{Var: pathVar, NodeOnly: pattern.Var})
		}
	}
	return patterns, pathBindings, nil
}

type pathBindingIterator struct {
	input    queryIterator
	tx       *Tx
	bindings []pathBinding
	budget   *queryBudget
}

func newPathBindingIterator(input queryIterator, tx *Tx, bindings []pathBinding, budget *queryBudget) queryIterator {
	if len(bindings) == 0 {
		return input
	}
	return &pathBindingIterator{
		input:    input,
		tx:       tx,
		bindings: bindings,
		budget:   budget,
	}
}

func (it *pathBindingIterator) Next() (queryRow, bool, error) {
	row, ok, err := it.input.Next()
	if err != nil || !ok {
		return queryRow{}, ok, err
	}
	for _, pb := range it.bindings {
		pv, err := materializePathValue(it.tx, row, pb, it.budget)
		if err != nil {
			return queryRow{}, false, err
		}
		row.set(pb.Var, boundValue{Value: pv, HasValue: true, Bound: true})
	}
	return row, true, nil
}

func (it *pathBindingIterator) Close() {
	it.input.Close()
}

func materializePathValue(tx *Tx, row queryRow, pb pathBinding, budget *queryBudget) (pathValue, error) {
	if pb.NodeOnly != "" {
		n, _ := row.get(pb.NodeOnly)
		return pathValue{Nodes: []boundValue{n}}, nil
	}
	if len(pb.Steps) == 0 {
		return pathValue{}, nil
	}
	firstNode, _ := row.get(pb.Steps[0].LeftVar)
	nodes := []boundValue{firstNode}
	var edges []boundValue
	for _, step := range pb.Steps {
		if !step.VariableLength {
			eb, _ := row.get(step.EdgeVar)
			rb, _ := row.get(step.RightVar)
			edges = append(edges, eb)
			nodes = append(nodes, rb)
			continue
		}
		ebVal, _ := row.get(step.EdgeVar)
		edgeList, _ := ebVal.Value.([]any)
		if len(edgeList) == 0 {
			continue
		}
		var currID uint64
		if len(nodes) > 0 && nodes[len(nodes)-1].Node != nil {
			currID = nodes[len(nodes)-1].Node.ID
		}
		for i, item := range edgeList {
			eb, _ := item.(boundValue)
			edges = append(edges, eb)
			if i < len(edgeList)-1 && eb.Edge != nil {
				nextID := eb.Edge.TargetID
				if nextID == currID {
					nextID = eb.Edge.SourceID
				}
				nextNode, err := budget.readNode(tx.graph, nextID)
				if err != nil {
					return pathValue{}, err
				}
				nodes = append(nodes, boundValue{Node: nextNode, Bound: true})
				currID = nextID
			}
		}
		rb, _ := row.get(step.RightVar)
		nodes = append(nodes, rb)
	}
	return pathValue{Nodes: nodes, Edges: edges}, nil
}
