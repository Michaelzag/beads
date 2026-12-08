package schema

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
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
		"cmd/bd/doctor/fix/validation.go:OrphanedDependencies":                   "schema.AcquirePublicationLock",
		"cmd/bd/doctor/fix/validation.go:ChildParentDependencies":                "schema.AcquirePublicationLock",
		"internal/doltserver/doltserver.go:flushDatabase":                        "schema.AcquirePublicationLock",
		"internal/storage/dolt/close_claim.go:CloseClaim":                        "withSeatPublicationTx",
		"internal/storage/dolt/ephemeral_routing.go:doltAddAndCommitInTx":        "", // only called inside fenced transactions
		"internal/storage/dolt/federation.go:publishFilteredBranch":              "", // isolated temporary branch working set, see TestFilteredPushStagedMainIsolation
		"internal/storage/dolt/issues.go:ReleaseClaimWithResult":                 "withRetryTx",
		"internal/storage/dolt/store.go:Commit":                                  "beginPublicationTx",
		"internal/storage/dolt/store.go:CommitWithConfig":                        "lockPublication",
		"internal/storage/dolt/store.go:tryAutoResolveMetadataConflicts":         "", // pullWithAutoResolve owns the pinned transaction
		"internal/storage/embeddeddolt/close_claim.go:CloseClaim":                "",
		"internal/storage/embeddeddolt/issues.go:ClaimAssignedIssue":             "",
		"internal/storage/embeddeddolt/issues.go:ReleaseClaimWithResult":         "",
		"internal/storage/embeddeddolt/version_control.go:Commit":                "",
		"internal/storage/embeddeddolt/version_control.go:MergeWithStrategy":     "withPublicationDBConn",
		"internal/storage/issueops/config_metadata.go:PublishConfigInTx":         "",
		"internal/storage/issueops/config_metadata.go:CommitAllInTx":             "",
		"internal/storage/embeddeddolt/version_control.go:PullRemote":            "", // embedded exclusive flock
		"internal/storage/embeddeddolt/version_control.go:PullFrom":              "", // embedded exclusive flock
		"internal/storage/versioncontrolops/remotes.go:Pull":                     "", // only reached by embedded callers
		"internal/storage/dolt/store.go:pullWithAutoResolve":                     "beginPublicationTx",
		"internal/storage/dolt/federation.go:pullPeerSQL":                        "beginPublicationTx",
		"internal/storage/dolt/store.go:pullFromRemote":                          "withPullPublication",
		"internal/storage/schema/schema.go:unstagePreExistingTables":             "",
		"internal/storage/versioncontrolops/branches.go:CheckoutBranch":          "",
		"internal/storage/versioncontrolops/version_control.go:Merge":            "",
		"internal/storage/versioncontrolops/version_control.go:ResolveConflicts": "",
		"internal/storage/schema/schema.go:MigrateUp":                            "",
		"internal/storage/schema/schema.go:stageSchemaTables":                    "",
		"internal/storage/uow/doltserver_tx.go:Commit":                           "",
		"internal/storage/domain/db/dolt.go:Add":                                 "",
		"internal/storage/domain/db/dolt.go:Commit":                              "",
		"internal/storage/versioncontrolops/commit.go:StageAndCommit":            "",
		"internal/storage/versioncontrolops/compact.go:Compact":                  "",
		"internal/storage/versioncontrolops/flatten.go:Flatten":                  "",
		"internal/storage/dolt/store.go:CommitExplicit":                          "withRetryTx",
		"internal/storage/dolt/store.go:Merge":                                   "lockPublication",
		"internal/storage/dolt/store.go:Checkout":                                "lockPublication",
		"internal/storage/dolt/store.go:Compact":                                 "schema.AcquirePublicationLock",
		"internal/storage/dolt/store.go:Flatten":                                 "schema.AcquirePublicationLock",
		"internal/storage/dolt/history.go:ResolveConflicts":                      "lockPublication",
		"internal/storage/dolt/config.go:PublishConfig":                          "withRetryTx",
		"internal/storage/dolt/transaction.go:runDoltTransaction":                "schema.AcquirePublicationLock",
		"internal/storage/embeddeddolt/version_control.go:CommitExplicit":        "",
		"internal/storage/embeddeddolt/version_control.go:Merge":                 "withPublicationDBConn",
		"internal/storage/embeddeddolt/version_control.go:Checkout":              "withPublicationDBConn",
		"internal/storage/embeddeddolt/version_control.go:ResolveConflicts":      "withPublicationDBConn",
		"internal/storage/embeddeddolt/transaction.go:commitTransactionHistory":  "",
		"internal/storage/embeddeddolt/config_metadata.go:PublishConfig":         "",
		"internal/storage/embeddeddolt/store.go:Compact":                         "",
		"internal/storage/embeddeddolt/store.go:Flatten":                         "",
		"internal/storage/embeddeddolt/store.go:ApplySchemaMigrations":           "",
		"internal/storage/embeddeddolt/store.go:initSchema":                      "",
		"internal/storage/schema/schema.go:unstageIgnoredTables":                 "",
		"internal/storage/schema/lock.go:MigrateUpWithLock":                      "AcquireMigrationLock",
		// The event ledger mutates only its own bd-event-ledger branch, on a
		// session switched to that branch, fenced by the per-database ledger
		// indexer lock (eventledger.LockName); it never stages or commits main.
		"internal/storage/eventledger/ledger.go:Init":               "s.lock",
		"internal/storage/eventledger/catchup.go:run":               "s.lock",
		"internal/storage/eventledger/ledger.go:commit":             "", // ledger-branch helper; callers hold the ledger lock
		"internal/storage/eventledger/apply.go:applyBatch":          "", // only reached from run under the ledger lock
		"internal/storage/eventledger/apply.go:tryBatch":            "", // only reached from applyBatch
		"internal/storage/eventledger/capture.go:capture":           "", // only reached from run under the ledger lock
		"internal/storage/eventledger/capture.go:commitObservation": "", // only reached from capture
		"internal/storage/eventledger/capture.go:planSteps":         "", // only reached from capture
		"internal/storage/eventledger/capture.go:persistPlan":       "", // only reached from planSteps
	}
	// Method dispatch through storage interfaces is covered by the runtime
	// concurrency matrix rather than this syntactic caller check.
	inheritedMethods := map[string]string{
		"internal/storage/dolt/ephemeral_routing.go:doltAddAndCommitInTx":       "private method; callers own the transaction",
		"internal/storage/dolt/federation.go:publishFilteredBranch":             "temporary branch",
		"internal/storage/dolt/store.go:tryAutoResolveMetadataConflicts":        "private method; pullWithAutoResolve owns the transaction",
		"internal/storage/embeddeddolt/version_control.go:PullRemote":           "embedded exclusive flock",
		"internal/storage/embeddeddolt/version_control.go:PullFrom":             "embedded exclusive flock",
		"internal/storage/embeddeddolt/close_claim.go:CloseClaim":               "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/embeddeddolt/issues.go:ClaimAssignedIssue":            "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/embeddeddolt/issues.go:ReleaseClaimWithResult":        "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/embeddeddolt/version_control.go:Commit":               "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/uow/doltserver_tx.go:Commit":                          "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/domain/db/dolt.go:Add":                                "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/domain/db/dolt.go:Commit":                             "reached through the storage interface; covered by the runtime concurrency matrix",
		"internal/storage/embeddeddolt/version_control.go:CommitExplicit":       "embedded exclusive flock; interface dispatch covered by runtime concurrency matrix",
		"internal/storage/embeddeddolt/transaction.go:commitTransactionHistory": "embedded exclusive flock; private method",
		"internal/storage/embeddeddolt/config_metadata.go:PublishConfig":        "embedded exclusive flock; interface dispatch covered by runtime concurrency matrix",
		"internal/storage/embeddeddolt/store.go:Compact":                        "embedded exclusive flock; interface dispatch covered by runtime concurrency matrix",
		"internal/storage/embeddeddolt/store.go:Flatten":                        "embedded exclusive flock; interface dispatch covered by runtime concurrency matrix",
		"internal/storage/embeddeddolt/store.go:ApplySchemaMigrations":          "embedded exclusive flock; interface dispatch covered by runtime concurrency matrix",
		"internal/storage/embeddeddolt/store.go:initSchema":                     "embedded exclusive flock; private method",
	}
	unfencedByDesign := map[string]string{
		"internal/storage/dolt/federation.go:pushRefToPeer":            "transfer",
		"internal/storage/dolt/federation.go:PullFrom":                 "transfer",
		"internal/storage/dolt/federation.go:Fetch":                    "transfer",
		"internal/storage/dolt/store.go:pushToRemote":                  "transfer",
		"internal/storage/dolt/store.go:AddRemote":                     "refs",
		"internal/storage/embeddeddolt/version_control.go:AddRemote":   "refs",
		"internal/storage/issueops/federation.go:AddRemoteIfNotExists": "refs",
		"cmd/bd/doctor/fix/remotes.go:RemoteConsistency":               "refs",
		"internal/storage/versioncontrolops/branches.go:CreateBranch":  "refs",
		"internal/storage/versioncontrolops/branches.go:DeleteBranch":  "refs",
		"internal/storage/versioncontrolops/remotes.go:RemoveRemote":   "refs",
		"internal/storage/versioncontrolops/remotes.go:Fetch":          "transfer",
		"internal/storage/versioncontrolops/remotes.go:Push":           "transfer",
		"internal/storage/versioncontrolops/remotes.go:ForcePush":      "transfer",
		"internal/storage/versioncontrolops/gc.go:DoltGC":              "maintenance",
		"internal/storage/versioncontrolops/clone.go:DoltClone":        "new-database",
	}
	files := make(map[string]string)
	parsed := make(map[string]*ast.File)
	fset := token.NewFileSet()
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
			file, err := parser.ParseFile(fset, path, src, 0)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			parsed[rel] = file
			for _, decl := range file.Decls {
				if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
					files[rel+":"+fn.Name.Name] = string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, violation := range publicationViolations(fset, parsed, allowed, unfencedByDesign, inheritedMethods) {
		t.Error(violation)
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
	before(dolt+"publication.go", "lockPublicationOnConn", "schema.AcquirePublicationLock", "context.WithValue")
	before(dolt+"publication.go", "lockPublicationOnDB", "db.Conn", "lockPublicationOnConn")
	// A publication scope may only be constructed by the session-acquisition
	// helper; the lock on some other connection never authorizes a write.
	for path, file := range parsed {
		if !strings.HasPrefix(path, dolt) {
			continue
		}
		for _, decl := range file.Decls {
			ast.Inspect(decl, func(node ast.Node) bool {
				lit, ok := node.(*ast.CompositeLit)
				if !ok {
					return true
				}
				typ, ok := lit.Type.(*ast.Ident)
				if ok && typ.Name == "publicationScope" {
					fn, ok := decl.(*ast.FuncDecl)
					if path != dolt+"publication.go" || !ok || fn.Name.Name != "lockPublicationOnConn" {
						t.Errorf("%s: publicationScope constructed outside lockPublicationOnConn", fset.Position(lit.Pos()))
					}
				}
				return true
			})
		}
	}
	before(dolt+"store.go", "withWriteTx", "beginPublicationTx", "fn(tx)")
	before(dolt+"store.go", "Commit", "beginPublicationTx", "DOLT_ADD")
	before(dolt+"store.go", "CommitWithConfig", "lockPublication", "DOLT_COMMIT")
	before(dolt+"store.go", "CommitPending", "lockPublication", "conn.QueryRowContext")
	before(dolt+"store.go", "CommitPending", "lockPublication", "buildBatchCommitMessage")
	before(dolt+"transaction.go", "runDoltTransaction", "schema.AcquirePublicationLock", "conn.BeginTx")
	before(dolt+"seat_publication.go", "withSeatPublicationTx", "schema.AcquireMigrationLock", "conn.BeginTx")
	before(dolt+"issues.go", "CreateIssue", "lockPublication", "withRetryTx")
	before(dolt+"issues.go", "CreateIssuesWithFullOptions", "lockPublication", "withRetryTx")
	before(dolt+"dependencies.go", "AddDependency", "lockPublication", "withRetryTx")
	before(dolt+"dependencies.go", "RemoveDependency", "lockPublication", "tx, finish")
	before(dolt+"federation.go", "publishFilteredBranch", "versioncontrolops.CheckoutBranch(ctx, conn, federationStagingBranch)", "conn.BeginTx")
	before(dolt+"store.go", "runPullPublication", "lockPublicationOnConn", "pull(ctx)")
	before(dolt+"store.go", "pullFromRemote", "commitBeforePull", "isGitProtocolRemote")
	before(dolt+"federation.go", "PullFrom", "commitBeforePull", "withPeerCredentials")
	before(dolt+"store.go", "doltCLIPull", "withCLIPullPublication", "cmd.CombinedOutput")
	before(dolt+"federation.go", "doltCLIPullFromPeer", "withCLIPullPublication", "cmd.CombinedOutput")
	before(dolt+"store.go", "withCLIPullPublication", "s.db.Conn", "lockPublicationOnConn")
	before(dolt+"store.go", "withCLIPullPublication", "lockPublicationOnConn", "return child(ctx)")
	before(dolt+"credentials.go", "withPeerCredentials", "fn(creds)", "updatePeerLastSync")
	before(dolt+"credentials.go", "ensureCredentialKey", "s.mu.Lock()", "lockPublication")
	before(dolt+"store.go", "pullWithAutoResolve", "beginPublicationTx", "tx.ExecContext")
	before(dolt+"federation.go", "pullPeerSQL", "beginPublicationTx", "DOLT_PULL")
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
	// The ledger takes its indexer lock before creating or resetting its
	// branch, and validates the committed ledger under that lock before it
	// discards any working set.
	const ledger = "internal/storage/eventledger/"
	before(ledger+"ledger.go", "Init", "s.lock", "DOLT_BRANCH")
	before(ledger+"catchup.go", "run", "s.lock", "DOLT_RESET")
	body := files[ledger+"catchup.go:run"]
	locked := strings.Index(body, "s.lock(")
	if locked < 0 {
		t.Errorf("%scatchup.go:run must take the ledger lock", ledger)
	} else if validate, reset := strings.Index(body[locked:], "readStatus("), strings.Index(body[locked:], "DOLT_RESET"); validate < 0 || reset < 0 || validate > reset {
		t.Errorf("%scatchup.go:run must validate the committed ledger under its lock before DOLT_RESET", ledger)
	}
}
