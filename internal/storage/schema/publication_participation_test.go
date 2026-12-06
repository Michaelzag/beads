package schema

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Audit the low-level SQL publication sites, not just the CLI names. A new
// staging/commit literal must be accompanied by an explicit review of its
// enclosing mutation scope. SQL migrations run inside MigrateUpWithLock;
// embedded callers are protected by the embedded backend's exclusive flock.
func TestPublicationParticipation(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	allowed := map[string]string{
		"cmd/bd/doctor/fix/validation.go:OrphanedDependencies":               "schema.AcquirePublicationLock",
		"cmd/bd/doctor/fix/validation.go:ChildParentDependencies":            "schema.AcquirePublicationLock",
		"internal/doltserver/doltserver.go:flushDatabase":                    "schema.AcquirePublicationLock",
		"internal/storage/dolt/close_claim.go:CloseClaim":                    "withSeatPublicationTx",
		"internal/storage/dolt/ephemeral_routing.go:doltAddAndCommitInTx":    "", // only called inside fenced transactions
		"internal/storage/dolt/federation.go:publishFilteredBranch":          "", // isolated temporary branch working set, see TestFilteredPushStagedMainIsolation
		"internal/storage/dolt/issues.go:ReleaseClaimWithResult":             "withRetryTx",
		"internal/storage/dolt/store.go:Commit":                              "beginPublicationTx",
		"internal/storage/dolt/store.go:CommitWithConfig":                    "schema.AcquirePublicationLock",
		"internal/storage/dolt/store.go:tryAutoResolveMetadataConflicts":     "", // mergeFetched owns the pin and lock
		"internal/storage/embeddeddolt/close_claim.go:CloseClaim":            "",
		"internal/storage/embeddeddolt/issues.go:ClaimAssignedIssue":         "",
		"internal/storage/embeddeddolt/issues.go:ReleaseClaimWithResult":     "",
		"internal/storage/embeddeddolt/version_control.go:Commit":            "",
		"internal/storage/embeddeddolt/version_control.go:MergeWithStrategy": "withPublicationDBConn",
		"internal/storage/issueops/config_metadata.go:PublishConfigInTx":     "",
		"internal/storage/issueops/config_metadata.go:CommitAllInTx":         "",
		"internal/storage/schema/schema.go:MigrateUp":                        "",
		"internal/storage/schema/schema.go:stageSchemaTables":                "",
		"internal/storage/uow/doltserver_tx.go:Commit":                       "",
		"internal/storage/domain/db/dolt.go:Add":                             "",
		"internal/storage/domain/db/dolt.go:Commit":                          "",
		"internal/storage/versioncontrolops/commit.go:StageAndCommit":        "",
		"internal/storage/versioncontrolops/compact.go:Compact":              "",
		"internal/storage/versioncontrolops/flatten.go:Flatten":              "",
	}
	files := make(map[string]string)
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.Contains(path, "/testutil/") {
				return err
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, src, 0)
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				key := filepath.ToSlash(rel) + ":" + fn.Name.Name
				body := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
				files[key] = body
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					literal, ok := n.(*ast.BasicLit)
					if !ok || literal.Kind != token.STRING {
						return true
					}
					value, unquoteErr := strconv.Unquote(literal.Value)
					if unquoteErr != nil {
						return true
					}
					value = strings.ToUpper(value)
					if strings.Contains(value, "DOLT_ADD(") || strings.Contains(value, "DOLT_COMMIT(") || value == "DOLT_ADD" || value == "DOLT_COMMIT" {
						guard, ok := allowed[key]
						if !ok {
							t.Errorf("unreviewed publication site: %s", fset.Position(literal.Pos()))
						} else if guard != "" && !strings.Contains(body, guard) {
							t.Errorf("publication scope missing %s in %s", guard, key)
						}
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// Require the actual guard to precede the transaction/snapshot, including
	// two-phase writes. This catches the tempting regression of taking the
	// lock only around DOLT_ADD after the working mutation has been published.
	before := func(file, function, guard, mutation string) {
		t.Helper()
		body := files[file+":"+function]
		start, write := strings.Index(body, guard), strings.Index(body, mutation)
		if start < 0 || write < 0 || start >= write {
			t.Errorf("%s:%s must acquire %s before %s", file, function, guard, mutation)
		}
	}
	const dolt = "internal/storage/dolt/"
	before(dolt+"publication.go", "beginPublicationTx", "lockPublication", "conn.BeginTx")
	before(dolt+"publication.go", "lockPublication", "schema.AcquirePublicationLock", "context.WithValue")
	before(dolt+"store.go", "withWriteTx", "beginPublicationTx", "fn(tx)")
	before(dolt+"store.go", "Commit", "beginPublicationTx", "DOLT_ADD")
	before(dolt+"store.go", "CommitWithConfig", "schema.AcquirePublicationLock", "DOLT_COMMIT")
	before(dolt+"transaction.go", "runDoltTransaction", "schema.AcquirePublicationLock", "conn.BeginTx")
	before(dolt+"seat_publication.go", "withSeatPublicationTx", "schema.AcquireMigrationLock", "conn.BeginTx")
	before(dolt+"issues.go", "CreateIssue", "lockPublication", "withRetryTx")
	before(dolt+"issues.go", "CreateIssuesWithFullOptions", "lockPublication", "withRetryTx")
	before(dolt+"dependencies.go", "AddDependency", "lockPublication", "withRetryTx")
	before(dolt+"dependencies.go", "RemoveDependency", "lockPublication", "tx, finish")
	before(dolt+"federation.go", "publishFilteredBranch", "versioncontrolops.CheckoutBranch(ctx, conn, federationStagingBranch)", "conn.BeginTx")
	before(dolt+"store.go", "mergeFetched", "schema.AcquirePublicationLock", "conn.BeginTx")
	before("internal/storage/embeddeddolt/version_control.go", "pullOnConn", "schema.AcquirePublicationLock", "DOLT_MERGE")
	before(dolt+"store.go", "CommitExplicit", "withRetryTx", "issueops.CommitAllInTx")
	before(dolt+"config.go", "PublishConfig", "withRetryTx", "issueops.PublishConfigInTx")
	before(dolt+"store.go", "doltAddAndCommit", "beginPublicationTx", "s.doltAddAndCommitInTx")
	before(dolt+"issues.go", "UpdateIssue", "beginPublicationTx", "issueops.UpdateIssueInTx")
	before(dolt+"issues.go", "claimIssue", "beginPublicationTx", "issueops.ClaimIssueInTx")
	before(dolt+"issues.go", "CloseIssue", "beginPublicationTx", "issueops.CloseIssueInTx")
	before(dolt+"issues.go", "ClaimReadyIssue", "beginPublicationTx", "issueops.ClaimReadyIssueInTx")
	before(dolt+"issues.go", "ReleaseClaimWithResult", "withRetryTx", "issueops.ReleaseClaimInTx")
	before(dolt+"issues.go", "ClaimAssignedIssue", "withSeatPublicationTx", "issueops.ClaimAssignedIssueInTx")
	before(dolt+"store.go", "Flatten", "schema.AcquirePublicationLock", "versioncontrolops.Flatten")
	before(dolt+"store.go", "Compact", "schema.AcquirePublicationLock", "versioncontrolops.Compact")
	before("internal/storage/uow/dolt_sql_provider.go", "BeginTx", "schema.AcquirePublicationLock", "START TRANSACTION")
	before("internal/storage/schema/lock.go", "MigrateUpWithLock", "AcquireMigrationLock", "MigrateUp(ctx")
	before("cmd/bd/doctor/fix/validation.go", "OrphanedDependencies", "schema.AcquirePublicationLock", "conn.BeginTx")
	before("cmd/bd/doctor/fix/validation.go", "ChildParentDependencies", "schema.AcquirePublicationLock", "conn.BeginTx")
	before("internal/doltserver/doltserver.go", "flushDatabase", "schema.AcquirePublicationLock", "SELECT COUNT")
}
