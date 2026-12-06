package schema

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

var sharedProcedures = []string{"DOLT_ADD", "DOLT_COMMIT", "DOLT_MERGE", "DOLT_CONFLICTS_RESOLVE", "DOLT_RESET", "DOLT_REVERT", "DOLT_CHERRY_PICK", "DOLT_REBASE", "DOLT_PULL", "DOLT_CHECKOUT", "DOLT_STASH"}
var otherProcedures = []string{"DOLT_PUSH", "DOLT_FETCH", "DOLT_GC", "DOLT_BRANCH", "DOLT_REMOTE", "DOLT_CLONE"}
var sharedPattern = regexp.MustCompile(`(?i)\b(?:` + strings.Join(sharedProcedures, "|") + `)\s*\(`)
var otherPattern = regexp.MustCompile(`(?i)\b(?:` + strings.Join(otherProcedures, "|") + `)\s*\(`)

func callName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return callName(e.X) + "." + e.Sel.Name
	}
	return ""
}

// mutationPositions maps literals in deferred function bodies to their first
// use, rather than the position at which the closure was declared.
func mutationPositions(body *ast.BlockStmt) map[*ast.BasicLit]token.Pos {
	positions := map[*ast.BasicLit]token.Pos{}
	mark := func(fn *ast.FuncLit, pos token.Pos) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				positions[lit] = pos
			}
			return true
		})
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for i, expr := range n.Rhs {
				fn, ok := expr.(*ast.FuncLit)
				if !ok || i >= len(n.Lhs) {
					continue
				}
				id, ok := n.Lhs[i].(*ast.Ident)
				if !ok || id.Obj == nil {
					continue
				}
				var first token.Pos
				ast.Inspect(body, func(node ast.Node) bool {
					ref, ok := node.(*ast.Ident)
					if ok && ref.Obj == id.Obj && ref.Pos() > n.End() && (first == token.NoPos || ref.Pos() < first) {
						first = ref.Pos()
					}
					return true
				})
				if first != token.NoPos {
					mark(fn, first)
				}
			}
		case *ast.CallExpr:
			for _, arg := range n.Args {
				if fn, ok := arg.(*ast.FuncLit); ok {
					mark(fn, n.Pos())
				}
			}
		}
		return true
	})
	return positions
}

func publicationViolations(fset *token.FileSet, files map[string]*ast.File, allowed, unfenced, inheritedMethods map[string]string) []string {
	var violations []string
	seen := map[string]bool{}
	for path, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			key := path + ":" + fn.Name.Name
			seen[key] = true
			guard, isAllowed := allowed[key]
			category, isUnfenced := unfenced[key]
			var firstShared, guardPos token.Pos
			var firstAny token.Pos
			positions := mutationPositions(fn.Body)
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok && guard != "" && (callName(call.Fun) == guard || strings.HasSuffix(callName(call.Fun), "."+guard)) && (guardPos == token.NoPos || call.Pos() < guardPos) {
					guardPos = call.Pos()
				}
				lit, ok := n.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				value, err := strconv.Unquote(lit.Value)
				if err != nil {
					return true
				}
				pos := lit.Pos()
				if effective, ok := positions[lit]; ok {
					pos = effective
				}
				if sharedPattern.MatchString(value) && (firstShared == token.NoPos || pos < firstShared) {
					firstShared = pos
				}
				if (sharedPattern.MatchString(value) || otherPattern.MatchString(value)) && (firstAny == token.NoPos || lit.Pos() < firstAny) {
					firstAny = lit.Pos()
				}
				return true
			})
			if firstAny != token.NoPos && !isAllowed && !isUnfenced {
				violations = append(violations, fmt.Sprintf("unreviewed publication site: %s (%s)", fset.Position(firstAny), key))
			}
			if isAllowed && guard != "" && firstShared != token.NoPos {
				if guardPos == token.NoPos {
					violations = append(violations, fmt.Sprintf("publication scope missing %s in %s", guard, key))
				} else if guardPos > firstShared {
					violations = append(violations, fmt.Sprintf("publication guard after shared procedure in %s", key))
				}
			}
			if isUnfenced && firstShared != token.NoPos && (category == "transfer" || category == "maintenance" || category == "refs") {
				violations = append(violations, fmt.Sprintf("%s category contains shared procedure: %s (%s)", category, fset.Position(firstShared), key))
			}
		}
	}
	for key, category := range unfenced {
		if category != "unreachable" {
			continue
		}
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}
		dir, name := filepath.ToSlash(filepath.Dir(parts[0])), parts[1]
		for filename, file := range files {
			aliases := map[string]bool{}
			for _, imp := range file.Imports {
				p, err := strconv.Unquote(imp.Path.Value)
				if err != nil || !strings.HasSuffix(p, "/"+dir) {
					continue
				}
				alias := path.Base(p)
				if imp.Name != nil {
					alias = imp.Name.Name
				}
				aliases[alias] = true
			}
			selectorNames := map[token.Pos]bool{}
			ast.Inspect(file, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					selectorNames[sel.Sel.Pos()] = true
					if id, ok := sel.X.(*ast.Ident); ok && aliases[id.Name] && sel.Sel.Name == name {
						violations = append(violations, fmt.Sprintf("unreachable function referenced: %s (%s)", fset.Position(sel.Pos()), key))
					}
				}
				if id, ok := n.(*ast.Ident); ok && !selectorNames[id.Pos()] && id.Name == name && (filepath.ToSlash(filepath.Dir(filename)) == dir || aliases["."]) && (id.Obj == nil || (id.Obj.Kind == ast.Fun && id.Obj.Pos() != id.Pos())) {
					violations = append(violations, fmt.Sprintf("unreachable function referenced: %s (%s)", fset.Position(id.Pos()), key))
				}
				return true
			})
		}
	}
	for key := range allowed {
		if !seen[key] {
			violations = append(violations, "stale allowed entry: "+key)
		}
	}
	for key := range unfenced {
		if !seen[key] {
			violations = append(violations, "stale unfenced entry: "+key)
		}
	}
	for key := range inheritedMethods {
		if !seen[key] {
			violations = append(violations, "stale inherited method entry: "+key)
		}
		if _, ok := allowed[key]; !ok {
			violations = append(violations, "inherited method not allowed: "+key)
		}
	}
	violations = append(violations, inheritedFunctionViolations(fset, files, allowed, inheritedMethods)...)
	return violations
}

func inheritedFunctionViolations(fset *token.FileSet, files map[string]*ast.File, allowed, methods map[string]string) []string {
	var violations []string
	for definition, guard := range allowed {
		if guard != "" {
			continue
		}
		if _, method := methods[definition]; method {
			continue
		}
		parts := strings.SplitN(definition, ":", 2)
		if len(parts) != 2 {
			continue
		}
		dir, name := filepath.ToSlash(filepath.Dir(parts[0])), parts[1]
		for filename, file := range files {
			aliases := map[string]bool{}
			for _, imp := range file.Imports {
				p, err := strconv.Unquote(imp.Path.Value)
				if err != nil || !strings.HasSuffix(p, "/"+dir) {
					continue
				}
				alias := path.Base(p)
				if imp.Name != nil {
					alias = imp.Name.Name
				}
				aliases[alias] = true
			}
			for _, decl := range file.Decls {
				var node ast.Node = decl
				caller := ""
				if fn, ok := decl.(*ast.FuncDecl); ok {
					if fn.Body == nil {
						continue
					}
					caller = filename + ":" + fn.Name.Name
					node = fn.Body
				}
				selectorNames := map[token.Pos]bool{}
				ast.Inspect(node, func(n ast.Node) bool {
					if sel, ok := n.(*ast.SelectorExpr); ok {
						selectorNames[sel.Sel.Pos()] = true
						if id, ok := sel.X.(*ast.Ident); ok && aliases[id.Name] && sel.Sel.Name == name {
							if _, ok := allowed[caller]; !ok {
								violations = append(violations, fmt.Sprintf("inherited helper %s referenced outside allowed function at %s (%s)", definition, fset.Position(sel.Pos()), caller))
							}
						}
					}
					if id, ok := n.(*ast.Ident); ok && !selectorNames[id.Pos()] && id.Name == name && (filepath.ToSlash(filepath.Dir(filename)) == dir || aliases["."]) && (id.Obj == nil || id.Obj.Kind == ast.Fun) {
						if _, ok := allowed[caller]; !ok {
							violations = append(violations, fmt.Sprintf("inherited helper %s referenced outside allowed function at %s (%s)", definition, fset.Position(id.Pos()), caller))
						}
					}
					return true
				})
			}
		}
	}
	return violations
}

func TestPublicationScannerCounterexamples(t *testing.T) {
	cases := []struct {
		name, source, want string
		allowed, unfenced  map[string]string
	}{
		{"unlisted", `func f(){ _ = "dolt_commit()" }`, "unreviewed publication site", nil, nil},
		{"late guard", `func f(){ _ = "DOLT_COMMIT()"; lock() }`, "guard after", map[string]string{"x.go:f": "lock"}, nil},
		{"missing guard", `func f(){ _ = "DOLT_COMMIT()" }`, "scope missing", map[string]string{"x.go:f": "lock"}, nil},
		{"merge missing guard", `func f(){ _ = "dolt_merge()" }`, "scope missing", map[string]string{"x.go:f": "lock"}, nil},
		{"refs mutation", `func f(){ _ = "DOLT_COMMIT()" }`, "category contains shared", nil, map[string]string{"x.go:f": "refs"}},
		{"stale", `func f(){}`, "stale allowed", map[string]string{"x.go:missing": "lock"}, nil},
		{"guarded", "func f(){ lock(); _ = `DOLT_COMMIT()` }", "", map[string]string{"x.go:f": "lock"}, nil},
		{"closure used early", `func f(){ p := func(){ _ = "DOLT_COMMIT()" }; p(); lock() }`, "guard after", map[string]string{"x.go:f": "lock"}, nil},
		{"closure used after", `func f(){ p := func(){ _ = "DOLT_COMMIT()" }; lock(); p() }`, "", map[string]string{"x.go:f": "lock"}, nil},
		{"inherited reference", `func f(){ _ = "DOLT_COMMIT()" }; func g(){ _ = f }`, "inherited helper", map[string]string{"x.go:f": ""}, nil},
		{"unreachable reference", `func f(){ _ = "DOLT_MERGE()" }; func g(){ _ = f }`, "unreachable function referenced", nil, map[string]string{"x.go:f": "unreachable"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "x.go", "package p\n"+tc.source, 0)
			if err != nil {
				t.Fatal(err)
			}
			got := publicationViolations(fset, map[string]*ast.File{"x.go": file}, tc.allowed, tc.unfenced, nil)
			if tc.want == "" && len(got) != 0 {
				t.Fatalf("unexpected violations: %v", got)
			}
			if tc.want != "" && (len(got) != 1 || !strings.Contains(got[0], tc.want)) {
				t.Fatalf("want %q, got %v", tc.want, got)
			}
		})
	}
}
