package engine

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Re-audited after removing unreachable parser helpers and guarding ORDER BY budget release.
const auditedCypherParserDigest = "663db5ceb0204647fb3b7317e8a1ead278bc899e7578a801d41de3f1752c9cb7"

func TestSupportedCypherGrammarContract(t *testing.T) {
	grammar, err := os.ReadFile(filepath.Join("testdata", "query_grammar.ebnf"))
	if err != nil {
		t.Fatal(err)
	}
	document, err := os.ReadFile(filepath.Join("..", "..", "docs", "engine_conformance.md"))
	if err != nil {
		t.Fatal(err)
	}
	const begin = "<!-- BEGIN supported-cypher-grammar -->"
	const end = "<!-- END supported-cypher-grammar -->"
	start := bytes.Index(document, []byte(begin))
	finish := bytes.Index(document, []byte(end))
	if bytes.Count(document, []byte(begin)) != 1 || bytes.Count(document, []byte(end)) != 1 || start < 0 || finish < 0 || finish <= start {
		t.Fatalf("docs/engine_conformance.md must contain one %s ... %s block", begin, end)
	}
	block := document[start+len(begin) : finish]
	if !bytes.Equal(block, markdownGrammarBlock(grammar)) {
		t.Fatal("documented Cypher grammar differs from the executable grammar contract")
	}

	digest := cypherParserDigest(t)
	if digest != auditedCypherParserDigest {
		t.Fatalf("Cypher parser changed (%s); audit the grammar, accepted/rejected matrix, and runtime conformance before updating auditedCypherParserDigest", digest)
	}
}

func markdownGrammarBlock(grammar []byte) []byte {
	newline := []byte("\n")
	if bytes.Contains(grammar, []byte("\r\n")) {
		newline = []byte("\r\n")
	}
	var want bytes.Buffer
	want.Write(newline)
	want.WriteString("```text")
	want.Write(newline)
	want.Write(grammar)
	want.WriteString("```")
	want.Write(newline)
	return want.Bytes()
}

func TestMarkdownGrammarBlockPreservesLineEndings(t *testing.T) {
	for _, grammar := range []string{"query = MATCH\n", "query = MATCH\r\n"} {
		newline := grammar[len(grammar)-1:]
		if strings.HasSuffix(grammar, "\r\n") {
			newline = "\r\n"
		}
		want := newline + "```text" + newline + grammar + "```" + newline
		if got := string(markdownGrammarBlock([]byte(grammar))); got != want {
			t.Fatalf("markdownGrammarBlock(%q) = %q, want %q", grammar, got, want)
		}
	}
}

func cypherParserDigest(t *testing.T) string {
	t.Helper()
	set := token.NewFileSet()
	paths, err := filepath.Glob("query*.go")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(paths)
	type parserFunction struct {
		file string
		decl *ast.FuncDecl
	}
	byName := make(map[string][]parserFunction)
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(set, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			if function, ok := declaration.(*ast.FuncDecl); ok {
				byName[function.Name.Name] = append(byName[function.Name.Name], parserFunction{file: path, decl: function})
			}
		}
	}
	reachable := make(map[*ast.FuncDecl]parserFunction)
	queue := append([]parserFunction(nil), byName["parseQuery"]...)
	for len(queue) != 0 {
		function := queue[0]
		queue = queue[1:]
		if _, ok := reachable[function.decl]; ok {
			continue
		}
		reachable[function.decl] = function
		ast.Inspect(function.decl.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			var name string
			switch called := call.Fun.(type) {
			case *ast.Ident:
				name = called.Name
			case *ast.SelectorExpr:
				name = called.Sel.Name
			}
			queue = append(queue, byName[name]...)
			return true
		})
	}
	functions := make([]parserFunction, 0, len(reachable))
	for _, function := range reachable {
		functions = append(functions, function)
	}
	sort.Slice(functions, func(i, j int) bool {
		if functions[i].file != functions[j].file {
			return functions[i].file < functions[j].file
		}
		return functions[i].decl.Pos() < functions[j].decl.Pos()
	})
	var source bytes.Buffer
	for _, function := range functions {
		if err := format.Node(&source, set, function.decl); err != nil {
			t.Fatal(err)
		}
		source.WriteByte('\n')
	}
	return fmt.Sprintf("%x", sha256.Sum256(source.Bytes()))
}

func TestQueryGrammarASTShape(t *testing.T) {
	plan, err := parseQuery("MATCH (n) WHERE n.a = 1 OR n.b = 2 AND NOT (n.c = 3 OR n.d = 4) RETURN n")
	if err != nil {
		t.Fatal(err)
	}
	or, ok := plan.wherePredicate.(booleanPredicate)
	if !ok || or.Operator != "OR" || len(or.Items) != 2 {
		t.Fatalf("root predicate = %#v, want two-item OR", plan.wherePredicate)
	}
	and, ok := or.Items[1].(booleanPredicate)
	if !ok || and.Operator != "AND" || len(and.Items) != 2 {
		t.Fatalf("right predicate = %#v, want two-item AND", or.Items[1])
	}
	not, ok := and.Items[1].(notPredicate)
	if !ok {
		t.Fatalf("AND right predicate = %#v, want NOT", and.Items[1])
	}
	parenthesized, ok := not.Item.(booleanPredicate)
	if !ok || parenthesized.Operator != "OR" || len(parenthesized.Items) != 2 {
		t.Fatalf("NOT predicate = %#v, want parenthesized two-item OR", not.Item)
	}

	plan, err = parseQuery("UNWIND $ids AS wanted MATCH (n) WHERE n.id = wanted SET n.active = true RETURN DISTINCT n.id AS id ORDER BY id SKIP 1 LIMIT 2")
	if err != nil {
		t.Fatal(err)
	}
	if plan.unwindClause == nil || len(plan.matchPatterns) != 1 || len(plan.whereClauses) != 1 || len(plan.setClauses) != 1 || plan.returnClause == nil || !plan.returnClause.Distinct || len(plan.orderClauses) != 1 || plan.skipExpr == nil || plan.limitExpr == nil {
		t.Fatalf("clause attachment changed: %#v", plan)
	}
}

func TestQueryGrammarMatrix(t *testing.T) {
	accepted := map[string]string{
		"union branches":                       `RETURN 1 AS x UNION RETURN 2 AS x`,
		"union all branches":                   `MATCH (n) RETURN n AS x LIMIT 1 UNION ALL RETURN null AS x`,
		"optional match":                       `OPTIONAL MATCH (n) RETURN n`,
		"correlated exists":                    `MATCH (n) WHERE NOT EXISTS { MATCH (n)-[:R]->(m) } RETURN n`,
		"with create":                          "MATCH (n) WITH n.name AS name CREATE (m:Copy {name: name}) RETURN m",
		"multiple create paths":                `CREATE (a:Person {name: 'Ada'})-[:KNOWS]->(b:Person {name: 'Bob'}), (team:Team {name: 'Ops'}) RETURN a.name, b.name, team.name`,
		"create node list":                     `CREATE (a:Person), (b:Person) RETURN id(a), id(b)`,
		"match create new endpoint":            `MATCH (a:Person) CREATE (a)-[:KNOWS]->(b:Person {name: 'Bob'}) RETURN b.name`,
		"sequential match":                     `MATCH (a:Person) MATCH (a)-[:KNOWS]->(b:Person) WHERE toLower(a.name) = 'ada' RETURN b.name`,
		"create anonymous node":                `CREATE ()`,
		"create labeled node":                  `CREATE (n:Person:Employee)`,
		"create node properties":               `CREATE (n:Person {name: "Alice", age: -1, ratio: 1.5, active: true, disabled: false, note: null, copy: $name, nested: {team: 'graph'}}) RETURN id(n) AS id`,
		"match anonymous node":                 `MATCH ()`,
		"match without terminal":               `MATCH (n)`,
		"match labeled node":                   `MATCH (n:Person:Employee) RETURN count(n)`,
		"match literal properties":             `MATCH (n:Person {name: 'Alice', active: true}) RETURN n.name AS name`,
		"match parameter properties":           `MATCH ({name: $name}) RETURN count(*) AS count`,
		"match multiple patterns":              `MATCH (a:Person), (b:Person) WHERE a.name = $a AND b.name = $b RETURN a.name AS source, b.name AS target`,
		"match typed edge":                     `MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS count`,
		"match bound edge":                     `MATCH (a)-[r:KNOWS]->(b) RETURN id(a) AS source, id(r) AS edge, id(b) AS target`,
		"match untyped edge":                   `MATCH (a)-[r]->(b) RETURN count(r) AS count`,
		"match endpoint properties":            `MATCH (:Person {name: $from})-[:KNOWS]->(:Person {name: $to}) RETURN count(*) AS count`,
		"match incoming edge":                  `MATCH (a)<-[r:KNOWS]-(b) RETURN a, r, b`,
		"match undirected edge":                `MATCH (a)-[r:KNOWS]-(b) RETURN a, r, b`,
		"match edge properties":                `MATCH (a)-[r:KNOWS {since: $since}]->(b) RETURN id(r)`,
		"match anonymous edge property":        `MATCH (a)-[:KNOWS {since: 2024}]->(b) RETURN b`,
		"match chained path":                   `MATCH (a)-[:KNOWS]->(b)-[:WORKS_WITH]->(c) RETURN c`,
		"match variable hops":                  `MATCH (a)-[r:KNOWS*0..3]->(b) RETURN r`,
		"quoted asterisks in edge identifiers": "MATCH (a)-[`r*x`:`a*b`]->(b) RETURN `r*x`",
		"quoted asterisks with variable hops":  "MATCH (a)-[`r*x`:`a*b`*1..3]->(b) RETURN `r*x`",
		"match chained directions":             `MATCH (a)<-[:KNOWS]-(b)-[:WORKS_WITH]-(c) RETURN a, b, c`,
		"match node property expression":       `MATCH (source), (copy {name: source.name}) RETURN copy`,
		"match edge property expression":       `MATCH (source), (a)-[r:KNOWS {since: source.since}]->(b) RETURN r`,
		"where string equality":                `MATCH (n) WHERE n.name = "Alice" RETURN n.name`,
		"where single quoted equality":         `MATCH (n) WHERE n.name = 'Alice' RETURN n.name`,
		"where parameter equality":             `MATCH (n) WHERE n.name = $name RETURN n.name`,
		"where numeric equality":               `MATCH (n) WHERE n.score = -1.5 RETURN n.score`,
		"where scientific float":               `MATCH (n) WHERE n.score = 1e3 RETURN n.score`,
		"where leading plus integer":           `MATCH (n) WHERE n.score = +1 RETURN n.score`,
		"where leading dot float":              `MATCH (n) WHERE n.score = .5 RETURN n.score`,
		"where boolean equality":               `MATCH (n) WHERE n.active = true RETURN n.active`,
		"where null equality":                  `MATCH (n) WHERE n.note = null RETURN n.note`,
		"where binding id":                     `MATCH (n) WHERE id(n) = $id RETURN id(n) AS id`,
		"where is null":                        `MATCH (n) WHERE n.note IS NULL RETURN count(n) AS count`,
		"where is not null":                    `MATCH (n) WHERE n.name IS NOT NULL RETURN count(n) AS count`,
		"where vector search":                  `MATCH (n) WHERE n.embedding <=> $vector RETURN n.name LIMIT 1`,
		"where full text search":               `MATCH (n) WHERE n.text @@ "graph" RETURN n.name LIMIT 1`,
		"where conjunction":                    `MATCH (n) WHERE n.active = true AND n.name IS NOT NULL RETURN n.name`,
		"where comparisons":                    `MATCH (n) WHERE n.age <> 1 AND n.age >= 2 AND n.age <= 3 AND n.age > 1 AND n.age < 4 RETURN n`,
		"where disjunction":                    `MATCH (n) WHERE n.active = true OR n.admin = true RETURN n`,
		"where not and parentheses":            `MATCH (n) WHERE NOT (n.active = true OR n.age < 18) RETURN n`,
		"where in parameter":                   `MATCH (n) WHERE n.kind IN $kinds RETURN n`,
		"where string predicates":              `MATCH (n) WHERE n.name STARTS WITH "A" OR n.name ENDS WITH $suffix OR n.name CONTAINS "mid" RETURN n`,
		"where property comparison":            `MATCH (n) WHERE n.min <= n.value RETURN n`,
		"where without terminal":               `MATCH (n) WHERE n.active = true`,
		"where then set":                       `MATCH (n) WHERE n.active = true SET n.checked = true`,
		"where then create edge":               `MATCH (a), (b) WHERE a.active = true CREATE (a)-[:KNOWS]->(b)`,
		"where then remove":                    `MATCH (n) WHERE n.active = true REMOVE n.active`,
		"where then delete":                    `MATCH (n) WHERE n.active = true DELETE n`,
		"where then detach delete":             `MATCH (n) WHERE n.active = true DETACH DELETE n`,
		"where in property expression":         `MATCH (n), (m) WHERE n.kind IN m.allowed RETURN n`,
		"where string property expression":     `MATCH (n), (m) WHERE n.name STARTS WITH m.prefix RETURN n`,
		"where id property expression":         `MATCH (n), (m) WHERE id(n) = m.nodeID RETURN n`,
		"return count star":                    `MATCH (n) RETURN count(*)`,
		"return literal":                       `RETURN 1 AS value`,
		"return arithmetic":                    `MATCH (n) RETURN n.age + 1 AS age`,
		"return compact identifier arithmetic": `MATCH (n) RETURN n.age-1 AS age`,
		"return scientific arithmetic":         `MATCH (n) RETURN 1e-3+n.age AS age`,
		"return count binding":                 `MATCH (n) RETURN count(n) AS count`,
		"return binding":                       `MATCH (n) RETURN n AS node`,
		"return property":                      `MATCH (n) RETURN n.name`,
		"return binding id":                    `MATCH (n) RETURN id(n) AS id`,
		"return multiple projections":          `MATCH (n) RETURN id(n) AS id, n.name AS name`,
		"return distinct":                      `MATCH (n) RETURN DISTINCT n.name AS name ORDER BY name`,
		"return distinct count":                `MATCH (n) RETURN DISTINCT count(*) AS count`,
		"return distinct projections":          `MATCH (n) RETURN DISTINCT n.name AS name, n.kind AS kind ORDER BY name`,
		"return distinct aggregate":            `MATCH (n) RETURN count(DISTINCT n.name) AS count`,
		"order by property":                    `MATCH (n) RETURN n.name ORDER BY n.name ASC`,
		"order by binding id":                  `MATCH (n) RETURN id(n) ORDER BY id(n) DESC`,
		"order by multiple expressions":        `MATCH (n) RETURN id(n), n.name ORDER BY n.name ASC, id(n) DESC LIMIT 2`,
		"order by return alias":                `MATCH (n) RETURN n.name AS name ORDER BY name`,
		"order by computed projection":         `MATCH (n:Person) RETURN toLower(n.name) AS lowered ORDER BY lowered`,
		"order by expression":                  `MATCH (n:Person) RETURN n.name ORDER BY size(n.tags) DESC`,
		"where generalized lhs":                `MATCH (n:Person) WHERE toLower(n.name) CONTAINS "a" AND coalesce(n.role, "x") IN ["x"] AND n IS NOT NULL RETURN n`,
		"case expression":                      `MATCH (n) RETURN CASE WHEN n.age >= 18 THEN "adult" ELSE "minor" END AS tier`,
		"indexing and slicing":                 `MATCH (n) RETURN n.tags[0] AS first, n.tags[1..3] AS mid, n[$k] AS dyn`,
		"extended builtin functions":           `MATCH (n) RETURN keys(n) AS k, lTrim(n.name) AS lt, rTrim(n.name) AS rt, left(n.name, 2) AS lf, right(n.name, 2) AS rg, reverse(n.tags) AS rv, toBoolean(n.flag) AS tb, ceil(n.score) AS c, floor(n.score) AS f, round(n.score) AS rnd, sign(n.score) AS sg, sqrt(n.score) AS sq, log(n.score) AS lg, log10(n.score) AS l10, exp(n.score) AS ex`,
		"path binding and functions":           `MATCH p = (a:Person)-[:KNOWS*1..2]->(b:Person) WHERE length(p) >= 1 RETURN p, nodes(p) AS ns, relationships(p) AS rs`,
		"edge start and end nodes":             `MATCH ()-[r:KNOWS]->() RETURN startNode(r) AS s, endNode(r) AS e`,
		"list comprehension":                   `MATCH (n) RETURN [x IN n.tags WHERE x <> "old" | toUpper(x)] AS tags`,
		"list predicates":                      `MATCH (n) WHERE any(x IN n.tags WHERE x = "go") AND all(x IN n.scores WHERE x > 0) AND none(x IN n.tags WHERE x = "bad") AND single(x IN n.tags WHERE x = "go") RETURN n`,
		"map projection":                       `MATCH (n) RETURN n { .name, tagCount: size(n.tags), .* } AS info`,
		"regex match":                          `MATCH (n) WHERE n.name =~ "Al.*" RETURN n`,
		"create then mutation":                 `CREATE (n) SET n.active = true`,
		"multiple terminals":                   `MATCH (n) SET n.active = true REMOVE n.name`,
		"delete then return":                   `MATCH (n) DELETE n RETURN n`,
		"count subquery":                       `MATCH (n) WHERE COUNT { MATCH (n)-[:KNOWS]->(m) } > 0 RETURN COUNT { MATCH (n)-[:KNOWS]->(m) } AS c`,
		"exists variable length":               `MATCH (n) WHERE EXISTS { MATCH (n)-[:KNOWS*1..2]->(m) } RETURN n`,
		"order by binding":                     `MATCH (n) RETURN n ORDER BY n`,
		"limit zero":                           `MATCH (n) RETURN n.name LIMIT 0`,
		"parameterized limit":                  `MATCH (n) RETURN n.name LIMIT $limit`,
		"skip and limit":                       `MATCH (n) RETURN n.name SKIP $skip LIMIT $limit`,
		"skip without limit":                   `MATCH (n) RETURN n.name SKIP 1`,
		"set property":                         `MATCH (n) SET n.name = $name`,
		"set property from property":           `MATCH (n) SET n.copy = n.name`,
		"set property null":                    `MATCH (n) SET n.name = null`,
		"replace properties":                   `MATCH (n) SET n = {name: $name}`,
		"merge properties":                     `MATCH (n) SET n += $properties`,
		"replace properties from property":     `MATCH (n), (source) SET n = source.properties`,
		"merge properties from property":       `MATCH (n), (source) SET n += source.properties`,
		"multiple set items":                   `MATCH (n) SET n.a = 1, n.b = 2`,
		"set then return":                      `MATCH (n) SET n.name = $name RETURN n.name AS name`,
		"set label":                            `MATCH (n) SET n:Active RETURN n`,
		"merge node actions":                   `MERGE (n:Person {name: $name}) ON CREATE SET n.created = true ON MATCH SET n.visits = n.visits + 1 SET n.active = true RETURN n`,
		"merge path":                           `MERGE (a:Person {name: $a})-[r:KNOWS]->(b:Person {name: $b}) RETURN r`,
		"match merge":                          `MATCH (n:Person) MERGE (n)-[:KNOWS]->(m:Person {name: $name}) RETURN m`,
		"unwind merge":                         `UNWIND $names AS name MERGE (n:Person {name: name}) RETURN n`,
		"with merge":                           `MATCH (n) WITH n.name AS name MERGE (m:Person {name: name}) RETURN m`,
		"create edge":                          `MATCH (a), (b) CREATE (a)-[:KNOWS {since: 2024}]->(b)`,
		"edge property expression":             `MATCH (a), (b) CREATE (a)-[:KNOWS {weight: b.weight}]->(b)`,
		"create edge then return":              `MATCH (a), (b) CREATE (a)-[r:KNOWS]->(b) RETURN id(r) AS id`,
		"create incoming edge":                 `MATCH (a), (b) CREATE (a)<-[r:KNOWS]-(b) RETURN id(r) AS id`,
		"remove property":                      `MATCH (n) REMOVE n.name`,
		"remove then return":                   `MATCH (n) REMOVE n.name RETURN n.name AS name`,
		"remove label":                         `MATCH (n) REMOVE n:Employee`,
		"remove multiple items":                `MATCH (n) REMOVE n.name, n:Employee`,
		"delete node":                          `MATCH (n) DELETE n`,
		"delete edge and nodes":                `MATCH (a)-[r]->(b) DELETE r, a, b`,
		"detach delete node":                   `MATCH (n) DETACH DELETE n`,
		"unwind parameter":                     `UNWIND $items AS item RETURN item AS value`,
		"unwind count":                         `UNWIND $items AS item RETURN count(item) AS count`,
		"unwind order and limit":               `UNWIND $items AS item RETURN item ORDER BY item DESC LIMIT 2`,
		"unwind create":                        `UNWIND $items AS item CREATE (n:Item {id: item.id}) RETURN n.id`,
		"unwind create without return":         `UNWIND $items AS item CREATE (n:Item {id: item.id})`,
		"unwind match return":                  `UNWIND $ids AS wanted MATCH (n:Item {id: wanted}) RETURN n.id`,
		"unwind match without terminal":        `UNWIND $ids AS wanted MATCH (n:Item {id: wanted})`,
		"unwind match mutation":                `UNWIND $ids AS wanted MATCH (n:Item) WHERE n.id = wanted SET n.active = true RETURN n.id`,
		"unwind match create edge":             `UNWIND $ids AS wanted MATCH (a:Item), (b:Item) WHERE a.id = wanted CREATE (a)-[:LINK]->(b)`,
		"unwind match remove":                  `UNWIND $ids AS wanted MATCH (n:Item) WHERE n.id = wanted REMOVE n.active`,
		"unwind match delete":                  `UNWIND $ids AS wanted MATCH (n:Item) WHERE n.id = wanted DELETE n`,
		"unwind match detach delete":           `UNWIND $ids AS wanted MATCH (n:Item) WHERE n.id = wanted DETACH DELETE n`,
		"quoted structural characters":         `MATCH (n {text: 'a,b) RETURN value AND more'}) RETURN n.text`,
		"escaped double quoted string":         `MATCH (n {text: "a\"b"}) RETURN n.text`,
		"nested map value":                     `CREATE (n {meta: {team: "graph", nested: {active: true}}})`,
		"trailing semicolon":                   `MATCH (n) RETURN n;`,
		"multiline whitespace":                 "MATCH\t(n)\nWHERE n.name = 'A  B'\r\nRETURN n.name;",
		"keyword identifier":                   `MATCH (RETURN) RETURN RETURN`,
		"function projection":                  `MATCH (n:Person) RETURN toLower(n.name) AS lowered`,
		"function and binding projection":      `MATCH (n:Person) RETURN n.name AS name, size(n.name) AS width`,
		"function in where comparison":         `MATCH (n:Person) WHERE n.name = toLower($name) RETURN n.name`,
		"function in set clause":               `MATCH (n:Person) SET n.slug = toLower(n.name) RETURN n.slug AS slug`,
		"function in create properties":        `CREATE (n:Tag {name: toLower("Mixed")}) RETURN n.name AS name`,
		"nested function call":                 `MATCH (n:Person) RETURN size(split(n.name, "a")) AS parts`,
		"function over unwind value":           `UNWIND $items AS item RETURN size(item.name) AS width`,
		"count property expression":            `MATCH (n) RETURN count(n.name) AS count`,
		"aggregate with group key":             `MATCH (n:Person) RETURN n.team AS team, count(*) AS total`,
		"aggregate sum with order":             `MATCH (n:Person) RETURN n.team AS team, sum(n.age) AS total ORDER BY total DESC LIMIT 1`,
		"aggregate collect":                    `MATCH (n:Person) RETURN collect(n.name) AS names`,
		"aggregate min max":                    `MATCH (n:Person) RETURN min(n.age) AS low, max(n.age) AS high`,
		"function with count projection":       `MATCH (n:Person) RETURN toLower(n.name) AS lowered, count(*) AS total`,
		"with passthrough":                     `MATCH (n) WITH n MATCH (n) RETURN count(*) AS count`,
		"with alias filter":                    `MATCH (n) WITH n AS m WHERE m.age >= 30 RETURN m.name AS name`,
		"with aggregate":                       `MATCH (n) WITH n.team AS team, count(*) AS total RETURN team AS team, total AS total`,
		"with ordered limit":                   `MATCH (n) WITH n ORDER BY n.age DESC LIMIT 2 MATCH (n) RETURN n.name AS name`,
		"with chained":                         `MATCH (n) WITH n AS m WITH m AS k RETURN k.name AS name`,
		"with distinct":                        `MATCH (n) WITH DISTINCT n.team AS team RETURN team AS team`,
		"with after unwind":                    `UNWIND $ids AS id WITH id AS value RETURN value AS value`,
		"with starts with filter":              `MATCH (n) WITH n WHERE n.name STARTS WITH 'A' RETURN n.name AS name`,
		"with three chained":                   `MATCH (n) WITH n AS a WITH a AS b WITH b AS c RETURN c.name AS name`,
		"with order by alias":                  `MATCH (n) WITH n.age AS age ORDER BY age DESC LIMIT 1 RETURN age AS age`,
		"list literal":                         `MATCH (n) WHERE n.kind IN ["a", "b"] RETURN n`,
		"count with projection list":           `MATCH (n) RETURN count(n), n.name`,
		"boolean projections":                  `RETURN true AS yes, false AS no`,
		"null projection":                      `RETURN null AS missing`,
		"literal with":                         `WITH true AS yes, false AS no, null AS missing RETURN yes, no, missing`,
		"literal count":                        `RETURN count(null) AS missing`,
		"quoted literal binding":               "WITH 7 AS `null` RETURN `null` AS value, count(`null`) AS present",
	}
	for name, query := range accepted {
		t.Run("accept/"+name, func(t *testing.T) {
			if _, err := parseQuery(query); err != nil {
				t.Fatalf("parseQuery(%q): %v", query, err)
			}
		})
	}

	rejected := map[string]string{
		"private count display":                      "MATCH (n) WITH count(*) RETURN `count(*)`",
		"decoded duplicate with":                     "MATCH (a), (b) WITH a AS b, `b` RETURN b",
		"empty query":                                ``,
		"lowercase keyword":                          `match (n) RETURN n`,
		"missing match pattern":                      `MATCH`,
		"empty where":                                `MATCH (n) WHERE`,
		"dangling boolean predicate":                 `MATCH (n) WHERE n.active = true AND RETURN n`,
		"unterminated node":                          `MATCH (n RETURN n`,
		"empty edge type":                            `MATCH (a)-[:]->(b) RETURN b`,
		"duplicate variable-hop delimiter":           `MATCH (a)-[r:LINK*1..2*3]->(b) RETURN r`,
		"unknown function":                           `MATCH (n:Person) RETURN nope(n.name) AS value`,
		"function arity too few":                     `MATCH (n:Person) RETURN toLower() AS lowered`,
		"function arity too many":                    `MATCH (n:Person) RETURN size(n.name, n.name) AS width`,
		"empty expression":                           `MATCH (n) SET n.name =`,
		"compact comparison":                         `MATCH (n) WHERE n.age=1 RETURN n`,
		"where cannot reference later match binding": `MATCH (a) WHERE b.x = 1 MATCH (b) RETURN a`,
		"compact assignment":                         `MATCH (n) SET n.age=1`,
		"empty parameter":                            `MATCH (n) SET n.name = $`,
		"unterminated string":                        `MATCH (n {name: 'Alice}) RETURN n`,
		"line comment":                               "MATCH (n) // comment\nRETURN n",
		"block comment":                              `MATCH (n) /* comment */ RETURN n`,
		"hex integer":                                `MATCH (n) WHERE n.value = 0x10 RETURN n`,
		"hex float":                                  `MATCH (n) WHERE n.value = 0x1p2 RETURN n`,
		"non-finite float":                           `MATCH (n) WHERE n.value = NaN RETURN n`,
		"infinite float":                             `MATCH (n) WHERE n.value = +Inf RETURN n`,
		"malformed exponent":                         `MATCH (n) WHERE n.value = 1e RETURN n`,
		"underscored number":                         `MATCH (n) WHERE n.value = 1_000 RETURN n`,
		"unknown property expression":                `MATCH (n) SET n.copy = missing.name`,
		"self create expression":                     `CREATE (n {copy: n.name})`,
		"repeated CREATE node cannot add properties": `CREATE (a)-[:R]->(a {x: 1})`,
		"self edge expression":                       `MATCH (a), (b) CREATE (a)-[r:KNOWS {copy: r.value}]->(b)`,
		"create edge missing type":                   `MATCH (a), (b) CREATE (a)-[]->(b)`,
		"create undirected edge":                     `MATCH (a), (b) CREATE (a)-[:KNOWS]-(b)`,
		"create edge trailing text":                  `MATCH (a), (b) CREATE (a)-[:KNOWS {since: 2024} trailing]->(b)`,
		"duplicate return alias":                     `MATCH (n) RETURN id(n) AS value, n.name AS value`,
		"distinct hidden order":                      `MATCH (n) RETURN DISTINCT n.name ORDER BY id(n)`,
		"empty distinct return":                      `MATCH (n) RETURN DISTINCT`,
		"negative limit":                             `MATCH (n) RETURN n LIMIT -1`,
		"negative skip":                              `MATCH (n) RETURN n SKIP -1`,
		"skip after limit":                           `MATCH (n) RETURN n LIMIT 1 SKIP 1`,
		"unknown order binding":                      `MATCH (n) RETURN n ORDER BY missing`,
		"union mismatched ordered columns":           `MATCH (n) RETURN n UNION MATCH (m) RETURN m`,
		"with as final clause":                       `MATCH (n) WITH n`,
		"with drops bindings":                        `MATCH (n) WITH n.name AS name RETURN n.name AS value`,
		"unwind without as":                          `UNWIND $items RETURN item`,
		"unwind without return":                      `UNWIND $items AS item`,
		"unwind twice":                               `UNWIND $items AS item UNWIND item AS nested RETURN nested`,
		"unwind root binding":                        `UNWIND item.values AS item RETURN item`,
		"unwind binding role conflict":               `UNWIND $items AS n MATCH (n) RETURN n`,
		"vector under or":                            `MATCH (n) WHERE n.embedding <=> $vector OR n.active = true RETURN n`,
		"full text under not":                        `MATCH (n) WHERE NOT n.text @@ $query RETURN n`,
		"not equals spelling":                        `MATCH (n) WHERE n.age != 1 RETURN n`,
		"invalid binding identifier":                 `MATCH (bad-name) RETURN bad-name`,
		"empty label":                                `CREATE (n:)`,
		"invalid label identifier":                   `CREATE (n:Bad-Label)`,
		"invalid property identifier":                `CREATE (n {bad-key: 1})`,
		"invalid return alias":                       `MATCH (n) RETURN n.name AS bad-alias`,
		"invalid count alias":                        `MATCH (n) RETURN count(n) AS bad-alias`,
		"invalid remove label":                       `MATCH (n) REMOVE n:Bad-Label`,
		"empty property value":                       `CREATE (n {name:})`,
		"duplicate property key":                     `CREATE (n {name: "Alice", name: "Bob"})`,
		"multiple semicolons":                        `MATCH (n) RETURN n;;`,
	}
	for name, query := range rejected {
		t.Run("reject/"+name, func(t *testing.T) {
			if _, err := parseQuery(query); err == nil {
				t.Fatalf("parseQuery(%q) unexpectedly succeeded", query)
			}
		})
	}
}
