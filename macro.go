package latticedb

import (
	"fmt"
	"slices"
	"strings"
	"sync"
)

// QueryMacro defines a deterministic, non-recursive Cypher scalar macro that
// expands inline before query parsing so all resource budgets and query caching
// remain intact.
type QueryMacro struct {
	Name   string
	Params []string
	Body   string
}

// MacroRegistry holds deterministic Cypher scalar macros.
type MacroRegistry struct {
	mu     sync.RWMutex
	macros map[string]QueryMacro
}

// NewMacroRegistry creates an empty deterministic Cypher macro registry.
func NewMacroRegistry() *MacroRegistry {
	return &MacroRegistry{macros: make(map[string]QueryMacro)}
}

// Register adds or replaces a non-recursive Cypher scalar macro.
func (r *MacroRegistry) Register(name string, params []string, body string) error {
	name = strings.TrimSpace(name)
	body = strings.TrimSpace(body)
	if name == "" || body == "" {
		return fmt.Errorf("%w: macro name and body must be non-empty", ErrInvalidArgument)
	}
	if containsMacroCall(body, name) {
		return fmt.Errorf("%w: recursive macro %q is not allowed", ErrInvalidArgument, name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.macros == nil {
		r.macros = make(map[string]QueryMacro)
	}
	r.macros[strings.ToLower(name)] = QueryMacro{
		Name:   name,
		Params: append([]string(nil), params...),
		Body:   body,
	}
	return nil
}

func containsMacroCall(body, name string) bool {
	target := name + "("
	inSingle := false
	inDouble := false
	for i := 0; i < len(body); i++ {
		ch := body[i]
		if ch == '\\' && (inSingle || inDouble) && i+1 < len(body) {
			i++
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if !inSingle && !inDouble && i+len(target) <= len(body) && strings.EqualFold(body[i:i+len(target)], target) {
			if i == 0 || (!isIdentByte(body[i-1]) && body[i-1] != '.') {
				return true
			}
		}
	}
	return false
}

// Drop removes a registered macro by name.
func (r *MacroRegistry) Drop(name string) {
	r.mu.Lock()
	delete(r.macros, strings.ToLower(strings.TrimSpace(name)))
	r.mu.Unlock()
}

// Expand rewrites registered macro calls in query into their inline Cypher
// expressions (up to 4 deterministic non-recursive expansion passes).
func (r *MacroRegistry) Expand(query string) (string, error) {
	r.mu.RLock()
	if len(r.macros) == 0 {
		r.mu.RUnlock()
		return query, nil
	}
	ordered := make([]QueryMacro, 0, len(r.macros))
	for _, v := range r.macros {
		ordered = append(ordered, v)
	}
	r.mu.RUnlock()

	slices.SortFunc(ordered, func(a, b QueryMacro) int {
		return strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	})

	current := query
	for pass := 0; pass < 4; pass++ {
		changed := false
		for _, macro := range ordered {
			next, did, err := expandSingleMacro(current, macro)
			if err != nil {
				return "", err
			}
			if did {
				current = next
				changed = true
			}
		}
		if !changed {
			return current, nil
		}
	}
	return "", fmt.Errorf("%w: macro expansion exceeded maximum depth (possible cycle)", ErrInvalidArgument)
}

func expandSingleMacro(query string, macro QueryMacro) (string, bool, error) {
	target := macro.Name + "("
	var out strings.Builder
	i := 0
	changed := false
	inSingleQuote := false
	inDoubleQuote := false

	for i < len(query) {
		ch := query[i]
		if ch == '\\' && (inSingleQuote || inDoubleQuote) && i+1 < len(query) {
			out.WriteByte(ch)
			out.WriteByte(query[i+1])
			i += 2
			continue
		}
		if ch == '\'' && !inDoubleQuote {
			inSingleQuote = !inSingleQuote
			out.WriteByte(ch)
			i++
			continue
		}
		if ch == '"' && !inSingleQuote {
			inDoubleQuote = !inDoubleQuote
			out.WriteByte(ch)
			i++
			continue
		}
		if !inSingleQuote && !inDoubleQuote && i+len(target) <= len(query) && strings.EqualFold(query[i:i+len(target)], target) {
			if i == 0 || (!isIdentByte(query[i-1]) && query[i-1] != '.') {
				argsStart := i + len(target)
				argsEnd, args, err := parseMacroCallArgs(query, argsStart)
				if err != nil {
					return "", false, err
				}
				if len(args) != len(macro.Params) {
					return "", false, fmt.Errorf("%w: macro %q expects %d arguments, got %d", ErrInvalidArgument, macro.Name, len(macro.Params), len(args))
				}
				expanded := substituteMacroParams(macro.Body, macro.Params, args)
				out.WriteByte('(')
				out.WriteString(expanded)
				out.WriteByte(')')
				i = argsEnd + 1
				changed = true
				continue
			}
		}
		out.WriteByte(ch)
		i++
	}
	return out.String(), changed, nil
}

func isIdentStartByte(b byte) bool {
	return b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isIdentByte(b byte) bool {
	return isIdentStartByte(b) || (b >= '0' && b <= '9')
}

func parseMacroCallArgs(s string, start int) (int, []string, error) {
	parenDepth := 1
	bracketDepth := 0
	braceDepth := 0
	inSingle := false
	inDouble := false
	var args []string
	argStart := start
	for i := start; i < len(s); i++ {
		c := s[i]
		if c == '\\' && (inSingle || inDouble) && i+1 < len(s) {
			i++
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
		} else if c == '"' && !inSingle {
			inDouble = !inDouble
		} else if !inSingle && !inDouble {
			switch c {
			case '(':
				parenDepth++
			case ')':
				parenDepth--
				if parenDepth == 0 {
					raw := strings.TrimSpace(s[argStart:i])
					if raw != "" || len(args) > 0 {
						args = append(args, raw)
					}
					return i, args, nil
				}
			case '[':
				bracketDepth++
			case ']':
				if bracketDepth > 0 {
					bracketDepth--
				}
			case '{':
				braceDepth++
			case '}':
				if braceDepth > 0 {
					braceDepth--
				}
			case ',':
				if parenDepth == 1 && bracketDepth == 0 && braceDepth == 0 {
					args = append(args, strings.TrimSpace(s[argStart:i]))
					argStart = i + 1
				}
			}
		}
	}
	return 0, nil, fmt.Errorf("%w: unterminated macro call", ErrInvalidArgument)
}

func substituteMacroParams(body string, params, args []string) string {
	paramMap := make(map[string]string, len(params))
	for i, p := range params {
		paramMap[p] = args[i]
	}
	var out strings.Builder
	i := 0
	inSingle := false
	inDouble := false
	inBacktick := false
	for i < len(body) {
		ch := body[i]
		if ch == '\\' && (inSingle || inDouble) && i+1 < len(body) {
			out.WriteByte(ch)
			out.WriteByte(body[i+1])
			i += 2
			continue
		}
		if ch == '\'' && !inDouble && !inBacktick {
			inSingle = !inSingle
			out.WriteByte(ch)
			i++
			continue
		}
		if ch == '"' && !inSingle && !inBacktick {
			inDouble = !inDouble
			out.WriteByte(ch)
			i++
			continue
		}
		if ch == '`' && !inSingle && !inDouble {
			inBacktick = !inBacktick
			out.WriteByte(ch)
			i++
			continue
		}
		if !inSingle && !inDouble && !inBacktick {
			if isIdentStartByte(ch) {
				precededByDot := i > 0 && body[i-1] == '.'
				start := i
				for i < len(body) && isIdentByte(body[i]) {
					i++
				}
				ident := body[start:i]
				if !precededByDot {
					if repl, ok := paramMap[ident]; ok {
						out.WriteByte('(')
						out.WriteString(repl)
						out.WriteByte(')')
						continue
					}
				}
				out.WriteString(ident)
				continue
			}
		}
		out.WriteByte(ch)
		i++
	}
	return out.String()
}
