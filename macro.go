package latticedb

import (
	"fmt"
	"strings"
	"sync"
	"unicode"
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
	if strings.Contains(strings.ToLower(body), strings.ToLower(name)+"(") {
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

// Drop removes a registered macro by name.
func (r *MacroRegistry) Drop(name string) {
	r.mu.Lock()
	delete(r.macros, strings.ToLower(strings.TrimSpace(name)))
	r.mu.Unlock()
}

// Expand rewrites registered macro calls in query into their inline Cypher
// expressions (up to 4 non-recursive expansion passes).
func (r *MacroRegistry) Expand(query string) (string, error) {
	r.mu.RLock()
	if len(r.macros) == 0 {
		r.mu.RUnlock()
		return query, nil
	}
	snapshot := make(map[string]QueryMacro, len(r.macros))
	for k, v := range r.macros {
		snapshot[k] = v
	}
	r.mu.RUnlock()

	current := query
	for pass := 0; pass < 4; pass++ {
		changed := false
		for _, macro := range snapshot {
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
	lowerQuery := strings.ToLower(query)
	target := strings.ToLower(macro.Name) + "("
	var out strings.Builder
	i := 0
	changed := false
	inSingleQuote := false
	inDoubleQuote := false

	for i < len(query) {
		ch := query[i]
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
		if !inSingleQuote && !inDoubleQuote && strings.HasPrefix(lowerQuery[i:], target) {
			// Ensure boundary before macro name (not part of a longer identifier).
			if i == 0 || !isIdentByte(query[i-1]) {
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

func isIdentByte(b byte) bool {
	return b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func parseMacroCallArgs(s string, start int) (int, []string, error) {
	depth := 1
	inSingle := false
	inDouble := false
	var args []string
	argStart := start
	for i := start; i < len(s); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
		} else if c == '"' && !inSingle {
			inDouble = !inDouble
		} else if !inSingle && !inDouble {
			switch c {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					raw := strings.TrimSpace(s[argStart:i])
					if raw != "" || len(args) > 0 {
						args = append(args, raw)
					}
					return i, args, nil
				}
			case ',':
				if depth == 1 {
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
	for i < len(body) {
		r := rune(body[i])
		if unicode.IsLetter(r) || r == '_' {
			start := i
			for i < len(body) && isIdentByte(body[i]) {
				i++
			}
			ident := body[start:i]
			if repl, ok := paramMap[ident]; ok {
				out.WriteString(repl)
			} else {
				out.WriteString(ident)
			}
			continue
		}
		out.WriteByte(body[i])
		i++
	}
	return out.String()
}
