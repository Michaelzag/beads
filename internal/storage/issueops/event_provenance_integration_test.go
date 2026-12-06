package issueops

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
)

// The event provenance fixture is explicitly pinned to a disposable local
// dolthub/dolt-sql-server:1.86.5 container and is run only by
// scripts/test-event-provenance.sh. That script runs this test binary inside
// the container twice: first with the fixed seed path absent
// (BEADS_TEST_EVENT_PROVENANCE=missing-key), then with a disposable seed copied
// into the container (BEADS_TEST_EVENT_PROVENANCE=present-key). Ordinary test
// runs skip it. Once opted in, every unmet precondition is fatal.
const (
	provenanceFixtureModeEnv = "BEADS_TEST_EVENT_PROVENANCE"
	provenanceFixtureMapEnv  = "ATLAS_BD_EVENT_REPO_MAP"
	provenanceFixtureSeed    = "/run/atlas/repo-provenance/signing.seed"
	provenanceFixtureDolt    = "1.86.5"
	provenanceFixtureDomain  = "atlas-bd-event-provenance:v1\x00"
	provenanceFixtureAuthor  = "Event Provenance Fixture <fixture@example.invalid>"
	provenanceFixtureProject = "f34f765a-a891-4c79-877b-dc41c5a6fd5d"
	provenanceFixtureRepoA   = "repo:fixture/alpha"
	provenanceFixtureRepoB   = "repo:fixture/beta"

	provenanceFixtureIDA int64 = 9000000001
	provenanceFixtureIDB int64 = 9000000002

	provenanceFixtureColumns = `id, issue_id, event_type, actor, old_value, new_value, comment,
		DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s'),
		repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id`
	provenanceFixtureNativeColumns = `id, issue_id, event_type, actor, old_value, new_value, comment,
		DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s')`
)

// provenanceFixtureRow is one persisted events row exactly as the database
// returns it, with the database-native creation time in the signed format.
type provenanceFixtureRow struct {
	ID, IssueID, EventType, Actor, CreatedAt string
	OldValue, NewValue, Comment              sql.NullString
	RepositoryID, Version                    sql.NullInt64
	ProjectID, ProvenanceIssueID             sql.NullString
	Signature                                []byte
}

type provenanceFixtureQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type provenanceFixtureExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type provenanceFixtureEntry struct {
	Label        string `json:"label"`
	RepositoryID int64  `json:"repository_id"`
}

type provenanceFixture struct {
	t        *testing.T
	ctx      context.Context
	conn     *sql.Conn
	database string
	key      ed25519.PublicKey // nil in missing-key mode

	// Every event actor durably written by this run, and the repository each
	// attributed actor must carry. Unlisted actors must be all NULL.
	actors     []string
	attributed map[string]int64
}

func present(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func TestEventProvenanceNativeWritersOnDolt(t *testing.T) {
	mode := os.Getenv(provenanceFixtureModeEnv)
	if mode == "" {
		t.Skip("explicitly pinned Docker fixture: run scripts/test-event-provenance.sh")
	}
	f := newProvenanceFixture(t, mode)
	historical := f.migrateWithHistoricalRow()
	pinned, legacy := f.writeLegacyRows()
	switch mode {
	case "missing-key":
		f.runMissingKey()
	case "present-key":
		f.runInterleavedRepositories()
		f.runUnprovableInputs()
		f.runRollback()
		f.runRename()
		f.runDeferredRename()
	}
	f.checkNoBackfill(historical, pinned, legacy)
	f.checkEventTables()
}

func newProvenanceFixture(t *testing.T, mode string) *provenanceFixture {
	t.Helper()
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatalf("event provenance fixture must run inside its disposable Docker container: %v", err)
	}
	f := &provenanceFixture{t: t, attributed: map[string]int64{}}
	switch mode {
	case "missing-key":
		if _, err := os.Lstat(provenanceFixtureSeed); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("missing-key mode requires %s to be absent (lstat: %v)", provenanceFixtureSeed, err)
		}
	case "present-key":
		seed, err := os.ReadFile(provenanceFixtureSeed)
		if err != nil {
			t.Fatalf("present-key mode requires the provisioned seed: %v", err)
		}
		if len(seed) != ed25519.SeedSize {
			t.Fatalf("present-key mode requires a %d-byte seed, got %d bytes", ed25519.SeedSize, len(seed))
		}
		// The verifier derives its key only from the seed the fixture
		// provisioned; it never trusts the stored fields or writer helpers.
		f.key = ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	default:
		t.Fatalf("%s must be missing-key or present-key, got %q", provenanceFixtureModeEnv, mode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	f.ctx = ctx
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "tcp", "127.0.0.1:3306"
	cfg.ParseTime, cfg.MultiStatements, cfg.InterpolateParams = true, true, true
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	f.must(err)
	t.Cleanup(func() { _ = admin.Close() })
	for deadline := time.Now().Add(60 * time.Second); ; {
		if err = admin.PingContext(ctx); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disposable Dolt server not reachable on 127.0.0.1:3306: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	var version string
	f.must(admin.QueryRowContext(ctx, "SELECT DOLT_VERSION()").Scan(&version))
	if version != provenanceFixtureDolt {
		t.Fatalf("fixture is pinned to Dolt %s, server reports %s", provenanceFixtureDolt, version)
	}

	f.database = "bd_event_provenance_" + strings.ReplaceAll(mode, "-", "_")
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+f.database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.ExecContext(context.Background(), "DROP DATABASE "+f.database); err != nil {
			t.Error(err)
		}
	})
	cfg.DBName = f.database
	db, err := sql.Open("mysql", cfg.FormatDSN())
	f.must(err)
	t.Cleanup(func() { _ = db.Close() })
	f.conn, err = db.Conn(ctx)
	f.must(err)
	t.Cleanup(func() { _ = f.conn.Close() })
	return f
}

// checkSchema pins the durable column contract: five nullable provenance
// columns with no default, and the native UUID default on id.
func (f *provenanceFixture) checkSchema() {
	f.t.Helper()
	want := map[string]string{
		"repository_id":        "bigint",
		"project_id":           "varchar(36)",
		"provenance_version":   "int",
		"provenance_signature": "varbinary(64)",
		"provenance_issue_id":  "varchar(255)",
	}
	rows, err := f.conn.QueryContext(f.ctx, `
		SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT
		FROM INFORMATION_SCHEMA.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'events'`)
	f.must(err)
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var name, columnType, nullable string
		var columnDefault sql.NullString
		f.must(rows.Scan(&name, &columnType, &nullable, &columnDefault))
		name = strings.ToLower(name)
		if name == "id" && !strings.Contains(strings.ToLower(columnDefault.String), "uuid()") {
			f.t.Fatalf("events.id lost its native UUID() default: %v", columnDefault)
		}
		wantType, ok := want[name]
		if !ok {
			continue
		}
		seen[name] = true
		if strings.ToLower(columnType) != wantType || nullable != "YES" || columnDefault.Valid {
			f.t.Fatalf("events.%s: got type %q nullable %q default %v, want nullable %s without default", name, columnType, nullable, columnDefault, wantType)
		}
	}
	f.must(rows.Err())
	if len(seen) != len(want) {
		f.t.Fatalf("events provenance columns missing: found %v", seen)
	}
}

// migrateWithHistoricalRow installs the actual migrations through 0051 using
// the embedded SQL export, commits a native pinned-writer event, then lets
// the normal migration manager apply 0052 to that existing schema and row.
func (f *provenanceFixture) migrateWithHistoricalRow() provenanceFixtureRow {
	f.t.Helper()
	f.setMap("")
	versions, err := schema.PendingVersions(f.ctx, f.conn)
	f.must(err)
	if len(versions) < 2 || versions[len(versions)-2] != 51 || versions[len(versions)-1] != 52 {
		f.t.Fatalf("fixture expects migrations ending in 0051 and 0052, got %v", versions)
	}
	// Match the beginning of the actual 0052 SQL, not a reconstructed
	// schema. Fail explicitly if the migration boundary changes.
	const migration52 = `SET @needs_add = (
    SELECT IF(COUNT(*) = 0, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'repository_id'
);`
	allSQL := schema.AllMigrationsSQL()
	before, _, found := strings.Cut(allSQL, migration52)
	if !found || strings.Count(allSQL, migration52) != 1 {
		f.t.Fatal("cannot locate the unique 0052 boundary in the embedded migrations")
	}
	// AllMigrationsSQL concatenates every file into one string. Execute
	// statements separately rather than sending that entire export as one
	// request, preserving migration order and session variables.
	for i, statement := range provenanceFixtureStatements(before) {
		if _, err := f.conn.ExecContext(f.ctx, statement); err != nil {
			f.t.Fatalf("pre-0052 statement %d failed: %v\n%s", i+1, err, statement)
		}
	}
	for _, version := range versions[:len(versions)-1] {
		f.exec(f.conn, "INSERT INTO schema_migrations (version) VALUES (?)", version)
	}
	version, err := schema.CurrentVersion(f.ctx, f.conn)
	f.must(err)
	if version != 51 {
		f.t.Fatalf("pre-provenance schema version is %d, want 51", version)
	}
	if n := f.count(f.conn, `SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'events'
		AND COLUMN_NAME IN ('repository_id', 'project_id', 'provenance_version', 'provenance_signature', 'provenance_issue_id')`); n != 0 {
		f.t.Fatalf("pre-0052 events already has %d provenance columns", n)
	}

	tx := f.begin()
	f.commit(tx, "fixture: schema 0051 before historical row")
	var preHistorical, historicalHash, migratedHash string
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&preHistorical))
	tx = f.begin()
	f.insertIssue(tx, "bd-prov-main", provenanceFixtureRepoA, "triage")
	// The exact statement the pinned writer used for comment events.
	f.exec(tx, `INSERT INTO events (issue_id, event_type, actor, comment) VALUES (?, ?, ?, ?)`,
		"bd-prov-main", types.EventCommented, "historical", "pinned writer row")
	f.commit(tx, "fixture: historical row on schema 0051")
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&historicalHash))
	var historical provenanceFixtureRow
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT "+provenanceFixtureNativeColumns+" FROM events AS OF 'HEAD' WHERE actor = 'historical'").
		Scan(&historical.ID, &historical.IssueID, &historical.EventType, &historical.Actor,
			&historical.OldValue, &historical.NewValue, &historical.Comment, &historical.CreatedAt))
	f.expectPayload(historical, "bd-prov-main", types.EventCommented, sql.NullString{}, sql.NullString{}, present("pinned writer row"))

	applied, err := schema.MigrateUp(f.ctx, f.conn)
	f.must(err)
	version, err = schema.CurrentVersion(f.ctx, f.conn)
	f.must(err)
	if applied != 1 || version != 52 {
		f.t.Fatalf("migration from 0051 applied %d main migrations and reached %d, want 1 and 52", applied, version)
	}
	f.checkSchema()
	f.track("historical", 0)
	f.checkNoBackfill(historical)
	migrated := f.read(f.conn, "events AS OF 'HEAD'", "historical")
	f.expectNull(migrated)
	if !reflect.DeepEqual(historical, migrated) {
		f.t.Fatalf("committed migration changed historical row: %+v -> %+v", historical, migrated)
	}

	// The project-wide reader still selects the original eight columns,
	// even when the commits it consumes straddle the new column schema.
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&migratedHash))
	if migratedHash == historicalHash {
		f.t.Fatal("0052 did not produce a new Dolt HEAD")
	}
	var snapshot provenanceFixtureRow
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT "+provenanceFixtureNativeColumns+" FROM events AS OF '"+historicalHash+"' WHERE actor = 'historical'").
		Scan(&snapshot.ID, &snapshot.IssueID, &snapshot.EventType, &snapshot.Actor,
			&snapshot.OldValue, &snapshot.NewValue, &snapshot.Comment, &snapshot.CreatedAt))
	if !reflect.DeepEqual(snapshot, historical) {
		f.t.Fatalf("native historical projection changed across migration: %+v -> %+v", historical, snapshot)
	}
	const nativeDiff = `SELECT to_id, to_issue_id, to_event_type, to_actor, to_old_value, to_new_value, to_comment,
		DATE_FORMAT(to_created_at, '%Y-%m-%d %H:%i:%s') FROM dolt_diff(?, ?, 'events') WHERE diff_type = 'added'`
	var added provenanceFixtureRow
	f.must(f.conn.QueryRowContext(f.ctx, nativeDiff+" AND from_id IS NULL AND to_id = ?", preHistorical, migratedHash, historical.ID).
		Scan(&added.ID, &added.IssueID, &added.EventType, &added.Actor,
			&added.OldValue, &added.NewValue, &added.Comment, &added.CreatedAt))
	if !reflect.DeepEqual(added, historical) {
		f.t.Fatalf("native addition spanning 0052 changed original payload: %+v -> %+v", historical, added)
	}
	const addedCount = "SELECT COUNT(*) FROM dolt_diff(?, ?, 'events') WHERE diff_type = 'added'"
	if n := f.count(f.conn, addedCount, preHistorical, migratedHash); n != 1 {
		f.t.Fatalf("native diff spanning historical event and migration returned %d adds, want one", n)
	}
	if n := f.count(f.conn, addedCount, historicalHash, migratedHash); n != 0 {
		f.t.Fatalf("0052-only diff returned %d spurious native event adds", n)
	}
	return historical
}

// provenanceFixtureStatements splits the embedded migration export without
// treating semicolons in quoted SQL or comments as statement boundaries.
func provenanceFixtureStatements(source string) []string {
	var statements []string
	start := 0
	hasSQL := false
	var quote byte
	lineComment, blockComment := false, false
	for i := 0; i < len(source); i++ {
		c := source[i]
		if lineComment {
			if c == '\n' {
				lineComment = false
			}
			continue
		}
		if blockComment {
			if c == '*' && i+1 < len(source) && source[i+1] == '/' {
				blockComment = false
				i++
			}
			continue
		}
		if quote != 0 {
			if c == '\\' && i+1 < len(source) {
				i++
			} else if c == quote {
				if i+1 < len(source) && source[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch {
		case c == '\'' || c == '"' || c == '`':
			quote = c
			hasSQL = true
		case c == '-' && i+1 < len(source) && source[i+1] == '-':
			lineComment = true
			i++
		case c == '#':
			lineComment = true
		case c == '/' && i+1 < len(source) && source[i+1] == '*':
			blockComment = true
			i++
		case c == ';':
			if hasSQL {
				statements = append(statements, strings.TrimSpace(source[start:i]))
			}
			start = i + 1
			hasSQL = false
		default:
			if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
				hasSQL = true
			}
		}
	}
	if hasSQL {
		statements = append(statements, strings.TrimSpace(source[start:]))
	}
	return statements
}

// writeLegacyRows also proves the pinned writer's INSERT still works after
// migration, and that the new native writer stays NULL without a map.
func (f *provenanceFixture) writeLegacyRows() (pinned, legacy provenanceFixtureRow) {
	f.t.Helper()
	f.setMap("")
	tx := f.begin()
	f.insertIssue(tx, "bd-prov-unmapped", "triage")
	f.insertIssue(tx, "bd-prov-overlap", provenanceFixtureRepoA)
	f.insertWisp(tx, "bd-prov-wisp", provenanceFixtureRepoA)
	// The exact statement the pinned writer used for comment events.
	f.exec(tx, `INSERT INTO events (issue_id, event_type, actor, comment) VALUES (?, ?, ?, ?)`,
		"bd-prov-main", types.EventCommented, "pinned-after-migration", "pinned writer row")
	f.must(AddCommentEventInTx(f.ctx, tx, "bd-prov-main", "legacy-unmapped", "before mapping"))
	f.commit(tx, "fixture: legacy rows before mapping")
	f.track("pinned-after-migration", 0)
	f.track("legacy-unmapped", 0)

	pinned = f.read(f.conn, "events", "pinned-after-migration")
	f.expectNull(pinned)
	f.expectPayload(pinned, "bd-prov-main", types.EventCommented, sql.NullString{}, sql.NullString{}, present("pinned writer row"))
	legacy = f.read(f.conn, "events", "legacy-unmapped")
	f.expectNull(legacy)
	f.expectPayload(legacy, "bd-prov-main", types.EventCommented, sql.NullString{}, sql.NullString{}, present("before mapping"))
	return pinned, legacy
}

// runMissingKey proves that a fully valid map and label still leave every
// native edit, comment and close event unattributed without the fixed seed.
func (f *provenanceFixture) runMissingKey() {
	f.t.Helper()
	f.setMap(f.validMap())
	const issue = "bd-prov-main"
	tx := f.begin()
	f.must(AddCommentEventInTx(f.ctx, tx, issue, "missing-key/comment", "no signing key"))
	f.update(tx, issue, "missing key edit", "missing-key/edit")
	f.close(tx, issue, "missing key close", "missing-key/close")
	f.commit(tx, "fixture: missing key")
	for _, actor := range []string{"missing-key/comment", "missing-key/edit", "missing-key/close"} {
		f.track(actor, 0)
		f.expectNull(f.read(f.conn, "events", actor))
	}
	f.expectPayload(f.read(f.conn, "events", "missing-key/comment"), issue, types.EventCommented, sql.NullString{}, sql.NullString{}, present("no signing key"))
	f.expectUpdatePayload(f.read(f.conn, "events", "missing-key/edit"), issue, issue, "missing key edit")
	f.expectPayload(f.read(f.conn, "events", "missing-key/close"), issue, types.EventClosed, present(""), present("missing key close"), sql.NullString{})
}

// runInterleavedRepositories writes edits and a close on both sides of a
// native repo relabel in one SQL transaction and one Dolt commit.
func (f *provenanceFixture) runInterleavedRepositories() {
	f.t.Helper()
	f.setMap(f.validMap())
	const issue, overlap, peer = "bd-prov-main", "bd-prov-overlap", "bd-prov-unmapped"
	type step struct {
		actor      string
		repository int64 // 0: all five fields must be NULL
	}
	var steps []step
	lo := f.now(f.conn)
	tx := f.begin()
	record := func(actor string, repository int64, issueID string) {
		f.t.Helper()
		r := f.read(tx, "events", actor)
		if repository == 0 {
			f.expectNull(r)
		} else {
			f.expectAttributed(r, repository, issueID)
		}
		steps = append(steps, step{actor, repository})
	}

	// Repository A, then the A->B relabel, then repository B.
	f.update(tx, issue, "edit A", "edit-A")
	record("edit-A", provenanceFixtureIDA, issue)
	f.must(AddCommentEventInTx(f.ctx, tx, issue, "comment-A-empty", ""))
	record("comment-A-empty", provenanceFixtureIDA, issue)
	f.must(RemoveLabelInTx(f.ctx, tx, "labels", "events", issue, provenanceFixtureRepoA, "remove-A"))
	record("remove-A", 0, issue)
	f.must(AddCommentEventInTx(f.ctx, tx, issue, "comment-no-repo", "between repositories"))
	record("comment-no-repo", 0, issue)
	f.must(AddLabelInTx(f.ctx, tx, "labels", "events", issue, provenanceFixtureRepoB, "add-B"))
	record("add-B", 0, issue)
	f.must(AddLabelInTx(f.ctx, tx, "labels", "events", issue, "reviewed", "label-B"))
	record("label-B", provenanceFixtureIDB, issue)
	f.update(tx, issue, "edit B", "edit-B")
	record("edit-B", provenanceFixtureIDB, issue)
	f.close(tx, issue, "done in B", "close-B")
	record("close-B", provenanceFixtureIDB, issue)

	// Overlapping transition: B is added before A is removed.
	f.must(AddLabelInTx(f.ctx, tx, "labels", "events", overlap, provenanceFixtureRepoB, "overlap-add-B"))
	record("overlap-add-B", 0, overlap)
	f.must(AddCommentEventInTx(f.ctx, tx, overlap, "overlap-both", "two primary labels"))
	record("overlap-both", 0, overlap)
	f.must(RemoveLabelInTx(f.ctx, tx, "labels", "events", overlap, provenanceFixtureRepoA, "overlap-remove-A"))
	record("overlap-remove-A", 0, overlap)
	f.must(AddCommentEventInTx(f.ctx, tx, overlap, "overlap-B", "only B remains"))
	record("overlap-B", provenanceFixtureIDB, overlap)

	// The same native writers on an unmapped issue: identical payloads.
	f.must(AddLabelInTx(f.ctx, tx, "labels", "events", peer, "reviewed", "peer-label"))
	record("peer-label", 0, peer)
	f.must(AddCommentEventInTx(f.ctx, tx, peer, "peer-comment-empty", ""))
	record("peer-comment-empty", 0, peer)

	// A non-durable wisp with a mapped repo label stays a native wisp event.
	f.must(AddCommentEventInTx(f.ctx, tx, "bd-prov-wisp", "wisp-comment", "wisp stays native"))
	if n := f.count(tx, "SELECT COUNT(*) FROM events WHERE actor = 'wisp-comment'"); n != 0 {
		f.t.Fatalf("wisp event written to durable events (%d rows)", n)
	}

	inTx := map[string]provenanceFixtureRow{}
	for _, s := range steps {
		inTx[s.actor] = f.read(tx, "events", s.actor)
	}
	f.commit(tx, "fixture: A then relabel then B")
	hi := f.now(f.conn)
	f.actors = append(f.actors, "wisp-comment")
	if n := f.count(f.conn, "SELECT COUNT(*) FROM wisp_events WHERE actor = 'wisp-comment' AND comment = 'wisp stays native' AND old_value = '' AND new_value = ''"); n != 1 {
		f.t.Fatalf("native wisp event payload changed (%d matching rows)", n)
	}

	for _, s := range steps {
		f.track(s.actor, s.repository)
		original := inTx[s.actor]
		if persisted := f.read(f.conn, "events", s.actor); !reflect.DeepEqual(original, persisted) {
			f.t.Fatalf("event %q changed after commit:\n in tx %+v\n after %+v", s.actor, original, persisted)
		}
		if head := f.read(f.conn, "events AS OF 'HEAD'", s.actor); !reflect.DeepEqual(original, head) {
			f.t.Fatalf("event %q differs in the Dolt HEAD commit:\n in tx %+v\n HEAD  %+v", s.actor, original, head)
		}
		if original.CreatedAt < lo || original.CreatedAt > hi {
			f.t.Fatalf("event %q created_at %s outside database time window [%s, %s]", s.actor, original.CreatedAt, lo, hi)
		}
	}

	a, b := inTx["edit-A"], inTx["edit-B"]
	if a.ID == b.ID || a.RepositoryID == b.RepositoryID {
		f.t.Fatalf("events A and B must keep distinct UUIDs and repositories: %s/%v vs %s/%v", a.ID, a.RepositoryID, b.ID, b.RepositoryID)
	}
	f.expectUpdatePayload(a, issue, issue, "edit A")
	f.expectUpdatePayload(b, issue, "edit A", "edit B")
	f.expectPayload(inTx["comment-A-empty"], issue, types.EventCommented, sql.NullString{}, sql.NullString{}, present(""))
	f.expectPayload(inTx["remove-A"], issue, types.EventLabelRemoved, sql.NullString{}, sql.NullString{}, present("Removed label: "+provenanceFixtureRepoA))
	f.expectPayload(inTx["comment-no-repo"], issue, types.EventCommented, sql.NullString{}, sql.NullString{}, present("between repositories"))
	f.expectPayload(inTx["add-B"], issue, types.EventLabelAdded, sql.NullString{}, sql.NullString{}, present("Added label: "+provenanceFixtureRepoB))
	f.expectPayload(inTx["label-B"], issue, types.EventLabelAdded, sql.NullString{}, sql.NullString{}, present("Added label: reviewed"))
	f.expectPayload(inTx["close-B"], issue, types.EventClosed, present(""), present("done in B"), sql.NullString{})
	f.expectPayload(inTx["overlap-add-B"], overlap, types.EventLabelAdded, sql.NullString{}, sql.NullString{}, present("Added label: "+provenanceFixtureRepoB))
	f.expectPayload(inTx["overlap-both"], overlap, types.EventCommented, sql.NullString{}, sql.NullString{}, present("two primary labels"))
	f.expectPayload(inTx["overlap-remove-A"], overlap, types.EventLabelRemoved, sql.NullString{}, sql.NullString{}, present("Removed label: "+provenanceFixtureRepoA))
	f.expectPayload(inTx["overlap-B"], overlap, types.EventCommented, sql.NullString{}, sql.NullString{}, present("only B remains"))
	for attributed, unattributed := range map[string]string{"label-B": "peer-label", "comment-A-empty": "peer-comment-empty"} {
		x, y := inTx[attributed], inTx[unattributed]
		if x.EventType != y.EventType || x.OldValue != y.OldValue || x.NewValue != y.NewValue || x.Comment != y.Comment {
			f.t.Fatalf("attribution changed the native payload: %q %+v vs %q %+v", attributed, x, unattributed, y)
		}
	}
}

// runUnprovableInputs covers every untrusted or unprovable input: each case
// still writes the native edit and comment events, with all five fields NULL.
func (f *provenanceFixture) runUnprovableInputs() {
	f.t.Helper()
	both := []provenanceFixtureEntry{{provenanceFixtureRepoA, provenanceFixtureIDA}, {provenanceFixtureRepoB, provenanceFixtureIDB}}
	valid := f.validMap()
	cases := []struct {
		name    string
		repoMap string // "" leaves the variable unset
		labels  []string
	}{
		{"absent-map", "", []string{provenanceFixtureRepoA}},
		{"malformed-map", "{", []string{provenanceFixtureRepoA}},
		{"bad-version", f.repoMap(f.database, 2, provenanceFixtureProject, both...), []string{provenanceFixtureRepoA}},
		{"noncanonical-project", f.repoMap(f.database, 1, strings.ToUpper(provenanceFixtureProject), both...), []string{provenanceFixtureRepoA}},
		{"unknown-field", strings.Replace(valid, `{"version"`, `{"unexpected":true,"version"`, 1), []string{provenanceFixtureRepoA}},
		{"wrong-database", f.repoMap(f.database+"_other", 1, provenanceFixtureProject, both...), []string{provenanceFixtureRepoA}},
		{"missing-mapping", f.repoMap(f.database, 1, provenanceFixtureProject, both[1]), []string{provenanceFixtureRepoA}},
		{"ambiguous-mapping", f.repoMap(f.database, 1, provenanceFixtureProject, both[0], both[1], provenanceFixtureEntry{provenanceFixtureRepoA, provenanceFixtureIDB}), []string{provenanceFixtureRepoA}},
		{"nonpositive-repository", f.repoMap(f.database, 1, provenanceFixtureProject, provenanceFixtureEntry{provenanceFixtureRepoA, 0}), []string{provenanceFixtureRepoA}},
		{"ambiguous-label", valid, []string{provenanceFixtureRepoA, provenanceFixtureRepoB}},
		{"missing-label", valid, []string{"triage"}},
		{"case-mismatch-label", valid, []string{"repo:fixture/Alpha"}},
		{"case-mismatch-prefix", valid, []string{"Repo:fixture/alpha"}},
	}
	for _, tc := range cases {
		issue := "bd-prov-" + tc.name
		f.setMap("")
		tx := f.begin()
		f.insertIssue(tx, issue, tc.labels...)
		f.commit(tx, "fixture: setup "+tc.name)

		f.setMap(tc.repoMap)
		tx = f.begin()
		f.must(AddCommentEventInTx(f.ctx, tx, issue, tc.name+"/comment", "unattributed"))
		f.update(tx, issue, "unattributed edit", tc.name+"/edit")
		f.commit(tx, "fixture: "+tc.name)
		for _, actor := range []string{tc.name + "/comment", tc.name + "/edit"} {
			f.track(actor, 0)
			f.expectNull(f.read(f.conn, "events", actor))
		}
		f.expectPayload(f.read(f.conn, "events", tc.name+"/comment"), issue, types.EventCommented, sql.NullString{}, sql.NullString{}, present("unattributed"))
		f.expectUpdatePayload(f.read(f.conn, "events", tc.name+"/edit"), issue, issue, "unattributed edit")
	}
}

// runRollback proves an attributed native event leaves no row once its
// transaction rolls back.
func (f *provenanceFixture) runRollback() {
	f.t.Helper()
	f.setMap(f.validMap())
	tx := f.begin()
	f.must(AddCommentEventInTx(f.ctx, tx, "bd-prov-main", "rollback", "not durable"))
	r := f.read(tx, "events", "rollback")
	f.expectAttributed(r, provenanceFixtureIDB, "bd-prov-main")
	f.must(tx.Rollback())
	for _, from := range []string{"events", "events AS OF 'HEAD'"} {
		if n := f.count(f.conn, "SELECT COUNT(*) FROM "+from+" WHERE actor = 'rollback' OR id = ?", r.ID); n != 0 {
			f.t.Fatalf("rolled-back attributed event survived in %s (%d rows)", from, n)
		}
	}
}

// runRename proves that a native rename preserves the original insertion
// snapshot, even though the events foreign key cascades in the current row.
// The modified row is not a fresh attributed event; the native rename is.
func (f *provenanceFixture) runRename() {
	f.t.Helper()
	const oldID, newID = "bd-prov-rename", "bd-prov-renamed"
	const originalActor, renameActor = "before-rename", "native-rename"
	f.setMap(f.validMap())
	tx := f.begin()
	f.insertIssue(tx, oldID, provenanceFixtureRepoA)
	f.commit(tx, "fixture: rename setup")
	var parent, insertionHash string
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&parent))

	tx = f.begin()
	f.must(AddCommentEventInTx(f.ctx, tx, oldID, originalActor, "signed before rename"))
	f.commit(tx, "fixture: signed event before rename")
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&insertionHash))
	originalSource := "events AS OF '" + insertionHash + "'"
	original := f.read(f.conn, originalSource, originalActor)
	f.expectPayload(original, oldID, types.EventCommented, sql.NullString{}, sql.NullString{}, present("signed before rename"))
	f.expectAttributed(original, provenanceFixtureIDA, oldID)
	f.track(originalActor, provenanceFixtureIDA)

	tx = f.begin()
	issue, err := GetIssueInTx(f.ctx, tx, oldID)
	f.must(err)
	f.must(UpdateIssueIDInTx(f.ctx, tx, oldID, newID, issue, renameActor))
	f.commit(tx, "fixture: native rename")
	var renameHash, renameParent string
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD'), DOLT_HASHOF('HEAD~1')").Scan(&renameHash, &renameParent))
	if renameHash == insertionHash || renameParent != insertionHash {
		f.t.Fatalf("rename commit %q parent %q, want a later commit directly after %q", renameHash, renameParent, insertionHash)
	}
	if snapshot := f.read(f.conn, originalSource, originalActor); !reflect.DeepEqual(snapshot, original) {
		f.t.Fatalf("original insertion snapshot changed after rename: %+v -> %+v", original, snapshot)
	}
	f.expectAttributed(f.read(f.conn, originalSource, originalActor), provenanceFixtureIDA, oldID)
	renameSource := "events AS OF '" + renameHash + "'"
	wantCurrent := original
	wantCurrent.IssueID = newID
	if current := f.read(f.conn, renameSource, originalActor); !reflect.DeepEqual(current, wantCurrent) {
		f.t.Fatalf("native cascade changed more than issue_id: got %+v, want %+v", current, wantCurrent)
	}
	f.expectAttributed(f.read(f.conn, renameSource, originalActor), provenanceFixtureIDA, oldID)
	if current := f.read(f.conn, "events", originalActor); !reflect.DeepEqual(current, wantCurrent) {
		f.t.Fatalf("live event differs from committed cascade: got %+v, want %+v", current, wantCurrent)
	}
	renamed := f.read(f.conn, renameSource, renameActor)
	f.expectPayload(renamed, newID, types.EventType("renamed"), present(oldID), present(newID), sql.NullString{})
	f.expectAttributed(renamed, provenanceFixtureIDA, newID)
	f.track(renameActor, provenanceFixtureIDA)

	// A feed of added events from commit diffs sees the original addition
	// at its insertion hash, not the later in-place FK modification.
	const diff = "SELECT COUNT(*) FROM dolt_diff(?, ?, 'events')"
	if n := f.count(f.conn, diff+" WHERE diff_type = 'added' AND to_id = ? AND to_issue_id = ? AND to_provenance_issue_id = ? AND from_id IS NULL", parent, insertionHash, original.ID, oldID, oldID); n != 1 {
		f.t.Fatalf("original signed event addition found %d times in insertion diff", n)
	}
	if n := f.count(f.conn, diff+" WHERE diff_type = 'modified' AND from_id = ? AND to_id = ? AND from_issue_id = ? AND to_issue_id = ? AND from_provenance_issue_id = ? AND to_provenance_issue_id = ?", insertionHash, renameHash, original.ID, original.ID, oldID, newID, oldID, oldID); n != 1 {
		f.t.Fatalf("original signed event FK modification found %d times in rename diff", n)
	}
	if n := f.count(f.conn, diff+" WHERE diff_type = 'added' AND to_id = ? AND to_issue_id = ? AND to_provenance_issue_id = ?", insertionHash, renameHash, renamed.ID, newID, newID); n != 1 {
		f.t.Fatalf("native rename event addition found %d times in rename diff", n)
	}
	if n := f.count(f.conn, diff+" WHERE diff_type = 'added'", insertionHash, renameHash); n != 1 {
		f.t.Fatalf("rename diff contains %d event additions, want only the native rename event", n)
	}
	if n := f.count(f.conn, diff, insertionHash, renameHash); n != 2 {
		f.t.Fatalf("rename diff contains %d event changes, want one modification and one addition", n)
	}
}

// runDeferredRename exercises SQL commits that leave changes in Dolt's
// working set until one later publication. The first committed addition of
// each event must carry its insertion identity, not the final native FK.
func (f *provenanceFixture) runDeferredRename() {
	f.t.Helper()
	const a, b, c = "bd-prov-deferred-a", "bd-prov-deferred-b", "bd-prov-deferred-c"
	const editActor, renameBActor, renameCActor = "deferred/edit", "deferred/rename-b", "deferred/rename-c"
	f.setMap(f.validMap())
	tx := f.begin()
	f.insertIssue(tx, a, provenanceFixtureRepoA)
	f.commit(tx, "fixture: deferred rename setup")
	var parent string
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&parent))

	// Native SQL transaction commits must not publish any events to Dolt HEAD.
	checkUnpublished := func() {
		f.t.Helper()
		var head string
		f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&head))
		if head != parent {
			f.t.Fatalf("SQL-only commit advanced Dolt HEAD from %q to %q", parent, head)
		}
		if n := f.count(f.conn, "SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE actor IN (?, ?, ?)", editActor, renameBActor, renameCActor); n != 0 {
			f.t.Fatalf("found %d prematurely published deferred events", n)
		}
	}

	tx = f.begin()
	f.update(tx, a, "deferred edit", editActor)
	edited := f.read(tx, "events", editActor)
	f.expectUpdatePayload(edited, a, a, "deferred edit")
	f.expectAttributed(edited, provenanceFixtureIDA, a)
	f.must(tx.Commit())
	checkUnpublished()

	tx = f.begin()
	issue, err := GetIssueInTx(f.ctx, tx, a)
	f.must(err)
	f.must(UpdateIssueIDInTx(f.ctx, tx, a, b, issue, renameBActor))
	renamedB := f.read(tx, "events", renameBActor)
	f.expectPayload(renamedB, b, types.EventType("renamed"), present(a), present(b), sql.NullString{})
	f.expectAttributed(renamedB, provenanceFixtureIDA, b)
	f.must(tx.Commit())
	checkUnpublished()

	tx = f.begin()
	issue, err = GetIssueInTx(f.ctx, tx, b)
	f.must(err)
	f.must(UpdateIssueIDInTx(f.ctx, tx, b, c, issue, renameCActor))
	renamedC := f.read(tx, "events", renameCActor)
	f.expectPayload(renamedC, c, types.EventType("renamed"), present(b), present(c), sql.NullString{})
	f.expectAttributed(renamedC, provenanceFixtureIDA, c)
	f.must(tx.Commit())
	checkUnpublished()

	// The three captured native UUIDs must now appear exactly once in the
	// working set, all with the final native issue_id, without re-signing.
	originals := []provenanceFixtureRow{edited, renamedB, renamedC}
	seen := map[string]bool{}
	for _, original := range originals {
		if seen[original.ID] {
			f.t.Fatalf("deferred native events reused UUID %s", original.ID)
		}
		seen[original.ID] = true
		f.track(original.Actor, provenanceFixtureIDA)
		wantCurrent := original
		wantCurrent.IssueID = c
		current := f.read(f.conn, "events", original.Actor)
		if !reflect.DeepEqual(current, wantCurrent) {
			f.t.Fatalf("deferred working event %q changed more than native issue_id: got %+v, want %+v", original.Actor, current, wantCurrent)
		}
		f.expectAttributed(current, provenanceFixtureIDA, original.IssueID)
	}

	// Publish the existing SQL working set, without writing any new events.
	tx = f.begin()
	f.commit(tx, "fixture: publish deferred edit and renames")
	var publication, publicationParent string
	f.must(f.conn.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF('HEAD'), DOLT_HASHOF('HEAD~1')").Scan(&publication, &publicationParent))
	if publication == parent || publicationParent != parent {
		f.t.Fatalf("deferred publication %q parent %q, want one commit after %q", publication, publicationParent, parent)
	}
	const diff = "SELECT COUNT(*) FROM dolt_diff(?, ?, 'events')"
	if n := f.count(f.conn, diff, parent, publication); n != len(originals) {
		f.t.Fatalf("deferred publication contains %d event changes, want %d additions only", n, len(originals))
	}
	const addition = `SELECT to_id, to_issue_id, to_event_type, to_actor, to_old_value, to_new_value, to_comment,
		DATE_FORMAT(to_created_at, '%Y-%m-%d %H:%i:%s'), to_repository_id, to_project_id,
		to_provenance_version, to_provenance_signature, to_provenance_issue_id
		FROM dolt_diff(?, ?, 'events') WHERE diff_type = 'added' AND from_id IS NULL AND to_id = ?`
	for _, original := range originals {
		if n := f.count(f.conn, diff+" WHERE diff_type = 'added' AND from_id IS NULL AND to_id = ?", parent, publication, original.ID); n != 1 {
			f.t.Fatalf("original deferred event %q UUID %s has %d first additions, want one", original.Actor, original.ID, n)
		}
		wantCurrent := original
		wantCurrent.IssueID = c
		added := f.scan(f.conn.QueryRowContext(f.ctx, addition, parent, publication, original.ID).Scan)
		if !reflect.DeepEqual(added, wantCurrent) {
			f.t.Fatalf("deferred event %q addition differs from captured insertion (except native issue_id): got %+v, want %+v", original.Actor, added, wantCurrent)
		}
		f.expectAttributed(added, provenanceFixtureIDA, original.IssueID)
		for _, source := range []string{"events", "events AS OF '" + publication + "'"} {
			if persisted := f.read(f.conn, source, original.Actor); !reflect.DeepEqual(persisted, wantCurrent) {
				f.t.Fatalf("deferred event %q in %s: got %+v, want %+v", original.Actor, source, persisted, wantCurrent)
			}
		}
	}
	// checkEventTables also compares the native feed by UUID to these
	// persisted rows, which still expose C rather than the signed A/B/C IDs.
}

// checkNoBackfill proves the rows written before any mapping are unchanged.
func (f *provenanceFixture) checkNoBackfill(rows ...provenanceFixtureRow) {
	f.t.Helper()
	for _, original := range rows {
		if persisted := f.read(f.conn, "events", original.Actor); !reflect.DeepEqual(original, persisted) {
			f.t.Fatalf("legacy event %q was rewritten: %+v -> %+v", original.Actor, original, persisted)
		}
	}
}

// checkEventTables checks every row this run wrote: the all-or-nothing
// invariant, the exact attributed set, unique native UUIDs, and that the
// unscoped native feed returns the stored rows unchanged.
func (f *provenanceFixture) checkEventTables() {
	f.t.Helper()
	if n := f.count(f.conn, `SELECT COUNT(*) FROM events WHERE NOT (
		(repository_id IS NULL AND project_id IS NULL AND provenance_version IS NULL AND provenance_signature IS NULL AND provenance_issue_id IS NULL) OR
		(repository_id IS NOT NULL AND project_id IS NOT NULL AND provenance_version IS NOT NULL AND provenance_signature IS NOT NULL AND provenance_issue_id IS NOT NULL))`); n != 0 {
		f.t.Fatalf("%d events carry partial provenance", n)
	}
	rows, err := f.conn.QueryContext(f.ctx, "SELECT "+provenanceFixtureColumns+" FROM events")
	f.must(err)
	var stored []provenanceFixtureRow
	for rows.Next() {
		stored = append(stored, f.scan(rows.Scan))
	}
	f.must(rows.Err())
	f.must(rows.Close())
	attributed := map[string]int64{}
	for _, r := range stored {
		if r.RepositoryID.Valid {
			attributed[r.Actor] = r.RepositoryID.Int64
			// The per-writer witnesses check the exact original identity;
			// all current attributed rows must still verify after any cascade.
			if !f.verify(f.database, r) {
				f.t.Fatalf("current event %q no longer verifies: %+v", r.Actor, r)
			}
		}
	}
	if !reflect.DeepEqual(attributed, f.attributed) {
		f.t.Fatalf("attributed events %v, want exactly %v", attributed, f.attributed)
	}

	native := map[string]provenanceFixtureRow{}
	var actors []string
	rows, err = f.conn.QueryContext(f.ctx, "SELECT "+provenanceFixtureNativeColumns+" FROM events UNION ALL SELECT "+provenanceFixtureNativeColumns+" FROM wisp_events")
	f.must(err)
	for rows.Next() {
		var r provenanceFixtureRow
		f.must(rows.Scan(&r.ID, &r.IssueID, &r.EventType, &r.Actor, &r.OldValue, &r.NewValue, &r.Comment, &r.CreatedAt))
		parsed, err := uuid.Parse(r.ID)
		if err != nil || parsed == uuid.Nil || parsed.String() != r.ID {
			f.t.Fatalf("event %q has non-canonical native UUID %q", r.Actor, r.ID)
		}
		if _, duplicate := native[r.ID]; duplicate {
			f.t.Fatalf("duplicate native event UUID %s", r.ID)
		}
		native[r.ID] = r
		actors = append(actors, r.Actor)
	}
	f.must(rows.Err())
	f.must(rows.Close())
	want := slices.Clone(f.actors)
	slices.Sort(want)
	slices.Sort(actors)
	if !slices.Equal(actors, want) {
		f.t.Fatalf("stored event actors %v, want %v", actors, want)
	}

	tx := f.begin()
	feed, err := GetAllEventsSinceInTx(f.ctx, tx, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
	f.must(err)
	f.must(tx.Rollback())
	if len(feed) != len(native) {
		f.t.Fatalf("unscoped native feed returned %d events, want %d", len(feed), len(native))
	}
	pointer := func(s sql.NullString) *string {
		if !s.Valid {
			return nil
		}
		return &s.String
	}
	for _, event := range feed {
		r, ok := native[event.ID]
		if !ok || event.IssueID != r.IssueID || string(event.EventType) != r.EventType || event.Actor != r.Actor ||
			event.CreatedAt.UTC().Format(time.DateTime) != r.CreatedAt ||
			!reflect.DeepEqual(event.OldValue, pointer(r.OldValue)) || !reflect.DeepEqual(event.NewValue, pointer(r.NewValue)) ||
			!reflect.DeepEqual(event.Comment, pointer(r.Comment)) {
			f.t.Fatalf("unscoped native feed event %+v differs from stored row %+v", event, r)
		}
		delete(native, event.ID) // Each native UUID must appear exactly once in the feed.
	}
}

// expectAttributed checks the exact persisted tuple and verifies the
// signature independently from the returned row, then proves that changing
// any signed column (including NULL versus empty) or the signature fails.
func (f *provenanceFixture) expectAttributed(r provenanceFixtureRow, repository int64, originalIssueID string) {
	f.t.Helper()
	if f.key == nil {
		f.t.Fatalf("event %q: attribution expected without a provisioned key", r.Actor)
	}
	if r.RepositoryID != (sql.NullInt64{Int64: repository, Valid: true}) || r.ProjectID != present(provenanceFixtureProject) ||
		r.Version != (sql.NullInt64{Int64: 1, Valid: true}) || r.ProvenanceIssueID != present(originalIssueID) || len(r.Signature) != ed25519.SignatureSize {
		f.t.Fatalf("event %q: provenance repository=%v project=%v version=%v issue=%v signature=%d bytes, want repository %d project %s version 1 issue %s and %d bytes",
			r.Actor, r.RepositoryID, r.ProjectID, r.Version, r.ProvenanceIssueID, len(r.Signature), repository, provenanceFixtureProject, originalIssueID, ed25519.SignatureSize)
	}
	if _, err := time.Parse(time.DateTime, r.CreatedAt); err != nil {
		f.t.Fatalf("event %q: created_at %q is not database-native YYYY-MM-DD HH:MM:SS", r.Actor, r.CreatedAt)
	}
	if !f.verify(f.database, r) {
		f.t.Fatalf("event %q: persisted row signature does not verify", r.Actor)
	}
	if f.verify(f.database+"_other", r) {
		f.t.Fatalf("event %q: signature verifies for another database", r.Actor)
	}
	toggle := func(s *sql.NullString) {
		if s.Valid && s.String == "" {
			*s = sql.NullString{}
		} else if !s.Valid {
			*s = present("")
		} else {
			s.String += "x"
		}
	}
	for name, tamper := range map[string]func(*provenanceFixtureRow){
		"id":                   func(c *provenanceFixtureRow) { c.ID = uuid.NewString() },
		"provenance_issue_id":  func(c *provenanceFixtureRow) { c.ProvenanceIssueID.String += "x" },
		"NULL preserved issue": func(c *provenanceFixtureRow) { c.ProvenanceIssueID = sql.NullString{} },
		"event_type":           func(c *provenanceFixtureRow) { c.EventType += "x" },
		"actor":                func(c *provenanceFixtureRow) { c.Actor += "x" },
		"old_value":            func(c *provenanceFixtureRow) { toggle(&c.OldValue) },
		"new_value":            func(c *provenanceFixtureRow) { toggle(&c.NewValue) },
		"comment":              func(c *provenanceFixtureRow) { toggle(&c.Comment) },
		"created_at":           func(c *provenanceFixtureRow) { c.CreatedAt = shiftProvenanceFixtureTime(f.t, c.CreatedAt) },
		"repository_id":        func(c *provenanceFixtureRow) { c.RepositoryID.Int64++ },
		"project_id":           func(c *provenanceFixtureRow) { c.ProjectID.String = uuid.NewString() },
		"provenance_version":   func(c *provenanceFixtureRow) { c.Version.Int64 = 2 },
		"provenance_signature": func(c *provenanceFixtureRow) { c.Signature[0] ^= 1 },
	} {
		c := r
		c.Signature = bytes.Clone(r.Signature)
		tamper(&c)
		if f.verify(f.database, c) {
			f.t.Fatalf("event %q: signature still verifies after tampering %s", r.Actor, name)
		}
	}
	// The mutable native foreign key is not the identity in the signed tuple.
	c := r
	c.IssueID += "x"
	if !f.verify(f.database, c) {
		f.t.Fatalf("event %q: signature depends on the current native issue_id", r.Actor)
	}
	if r.ProvenanceIssueID.String != r.IssueID {
		c = r
		c.ProvenanceIssueID = present(r.IssueID)
		if f.verify(f.database, c) {
			f.t.Fatalf("event %q: current native issue_id can replace the original signed identity", r.Actor)
		}
	}
}

// verify is the independent reader: it rebuilds the signed bytes from the
// stored row and the expected database, without writer helpers.
func (f *provenanceFixture) verify(database string, r provenanceFixtureRow) bool {
	f.t.Helper()
	if !r.ProvenanceIssueID.Valid {
		return false
	}
	value := func(s sql.NullString) any {
		if !s.Valid {
			return nil
		}
		return s.String
	}
	payload, err := json.Marshal([]any{database, r.ProjectID.String, r.RepositoryID.Int64, int(r.Version.Int64),
		r.ID, r.ProvenanceIssueID.String, r.EventType, r.Actor, value(r.OldValue), value(r.NewValue), value(r.Comment), r.CreatedAt})
	f.must(err)
	return ed25519.Verify(f.key, append([]byte(provenanceFixtureDomain), payload...), r.Signature)
}

func shiftProvenanceFixtureTime(t *testing.T, value string) string {
	t.Helper()
	parsed, err := time.Parse(time.DateTime, value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.Add(time.Second).Format(time.DateTime)
}

func (f *provenanceFixture) expectNull(r provenanceFixtureRow) {
	f.t.Helper()
	if r.RepositoryID.Valid || r.ProjectID.Valid || r.Version.Valid || r.Signature != nil || r.ProvenanceIssueID.Valid {
		f.t.Fatalf("event %q: expected all five provenance fields NULL, got repository=%v project=%v version=%v issue=%v signature=%d bytes",
			r.Actor, r.RepositoryID, r.ProjectID, r.Version, r.ProvenanceIssueID, len(r.Signature))
	}
}

func (f *provenanceFixture) expectPayload(r provenanceFixtureRow, issueID string, eventType types.EventType, oldValue, newValue, comment sql.NullString) {
	f.t.Helper()
	if r.IssueID != issueID || r.EventType != string(eventType) || r.OldValue != oldValue || r.NewValue != newValue || r.Comment != comment {
		f.t.Fatalf("event %q: native payload %+v, want issue %s type %s old %v new %v comment %v",
			r.Actor, r, issueID, eventType, oldValue, newValue, comment)
	}
}

// expectUpdatePayload checks UpdateIssueInTx's native payload: the prior
// issue JSON as old_value and the exact update map as new_value.
func (f *provenanceFixture) expectUpdatePayload(r provenanceFixtureRow, issueID, oldTitle, newTitle string) {
	f.t.Helper()
	newValue, err := json.Marshal(map[string]any{"title": newTitle})
	f.must(err)
	var old struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	}
	if !r.OldValue.Valid || json.Unmarshal([]byte(r.OldValue.String), &old) != nil || old.ID != issueID || old.Title != oldTitle {
		f.t.Fatalf("event %q: old_value %v is not the prior issue %s titled %q", r.Actor, r.OldValue, issueID, oldTitle)
	}
	f.expectPayload(r, issueID, types.EventUpdated, r.OldValue, present(string(newValue)), sql.NullString{})
}

func (f *provenanceFixture) validMap() string {
	return f.repoMap(f.database, 1, provenanceFixtureProject,
		provenanceFixtureEntry{provenanceFixtureRepoA, provenanceFixtureIDA},
		provenanceFixtureEntry{provenanceFixtureRepoB, provenanceFixtureIDB})
}

func (f *provenanceFixture) repoMap(database string, version int, projectID string, entries ...provenanceFixtureEntry) string {
	f.t.Helper()
	raw, err := json.Marshal(struct {
		Version      int                      `json:"version"`
		ProjectID    string                   `json:"project_id"`
		ProjectKey   string                   `json:"project_key"`
		Database     string                   `json:"database"`
		Repositories []provenanceFixtureEntry `json:"repositories"`
	}{version, projectID, "fixture-project", database, entries})
	f.must(err)
	return string(raw)
}

// setMap sets the per-invocation map, or unsets it for "".
func (f *provenanceFixture) setMap(raw string) {
	f.t.Helper()
	f.t.Setenv(provenanceFixtureMapEnv, raw)
	if raw == "" {
		f.must(os.Unsetenv(provenanceFixtureMapEnv))
	}
}

func (f *provenanceFixture) track(actor string, repository int64) {
	f.actors = append(f.actors, actor)
	if repository != 0 {
		f.attributed[actor] = repository
	}
}

func (f *provenanceFixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *provenanceFixture) exec(runner provenanceFixtureExecer, query string, args ...any) {
	f.t.Helper()
	_, err := runner.ExecContext(f.ctx, query, args...)
	f.must(err)
}

func (f *provenanceFixture) begin() *sql.Tx {
	f.t.Helper()
	tx, err := f.conn.BeginTx(f.ctx, nil)
	f.must(err)
	f.t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

// commit makes the transaction durable the way the native store does: one
// DOLT_COMMIT inside the SQL transaction, then COMMIT.
func (f *provenanceFixture) commit(tx *sql.Tx, message string) {
	f.t.Helper()
	f.exec(tx, "CALL DOLT_COMMIT('-Am', ?, '--author', ?)", message, provenanceFixtureAuthor)
	f.must(tx.Commit())
	if n := f.count(f.conn, "SELECT COUNT(*) FROM dolt_log WHERE message = ?", message); n != 1 {
		f.t.Fatalf("Dolt commit %q recorded %d times", message, n)
	}
}

func (f *provenanceFixture) insertIssue(tx *sql.Tx, id string, labels ...string) {
	f.t.Helper()
	f.exec(tx, `INSERT INTO issues (id, title, description, design, acceptance_criteria, notes) VALUES (?, ?, '', '', '', '')`, id, id)
	for _, label := range labels {
		f.must(AddLabelWithoutEventInTx(f.ctx, tx, "labels", id, label))
	}
}

func (f *provenanceFixture) insertWisp(tx *sql.Tx, id string, labels ...string) {
	f.t.Helper()
	f.exec(tx, `INSERT INTO wisps (id, title, description, design, acceptance_criteria, notes, ephemeral) VALUES (?, ?, '', '', '', '', 0)`, id, id)
	for _, label := range labels {
		f.must(AddLabelWithoutEventInTx(f.ctx, tx, "wisp_labels", id, label))
	}
}

func (f *provenanceFixture) update(tx *sql.Tx, issueID, title, actor string) {
	f.t.Helper()
	_, err := UpdateIssueInTx(f.ctx, tx, issueID, map[string]any{"title": title}, actor)
	f.must(err)
}

func (f *provenanceFixture) close(tx *sql.Tx, issueID, reason, actor string) {
	f.t.Helper()
	_, err := CloseIssueInTx(f.ctx, tx, issueID, reason, actor, "")
	f.must(err)
}

func (f *provenanceFixture) now(q provenanceFixtureQuerier) string {
	f.t.Helper()
	var now string
	f.must(q.QueryRowContext(f.ctx, "SELECT DATE_FORMAT(NOW(), '%Y-%m-%d %H:%i:%s')").Scan(&now))
	return now
}

func (f *provenanceFixture) count(q provenanceFixtureQuerier, query string, args ...any) int {
	f.t.Helper()
	var n int
	f.must(q.QueryRowContext(f.ctx, query, args...).Scan(&n))
	return n
}

func (f *provenanceFixture) scan(scan func(...any) error) provenanceFixtureRow {
	f.t.Helper()
	var r provenanceFixtureRow
	f.must(scan(&r.ID, &r.IssueID, &r.EventType, &r.Actor, &r.OldValue, &r.NewValue, &r.Comment, &r.CreatedAt,
		&r.RepositoryID, &r.ProjectID, &r.Version, &r.Signature, &r.ProvenanceIssueID))
	return r
}

// read returns the single row written by actor from the given events source.
func (f *provenanceFixture) read(q provenanceFixtureQuerier, from, actor string) provenanceFixtureRow {
	f.t.Helper()
	rows, err := q.QueryContext(f.ctx, "SELECT "+provenanceFixtureColumns+" FROM "+from+" WHERE actor = ?", actor)
	f.must(err)
	defer rows.Close()
	var found []provenanceFixtureRow
	for rows.Next() {
		found = append(found, f.scan(rows.Scan))
	}
	f.must(rows.Err())
	if len(found) != 1 {
		f.t.Fatalf("%s: want exactly one event by %q, got %d", from, actor, len(found))
	}
	r := found[0]
	parsed, err := uuid.Parse(r.ID)
	if err != nil || parsed == uuid.Nil || parsed.String() != r.ID {
		f.t.Fatalf("event %q has non-canonical native UUID %q", actor, r.ID)
	}
	return r
}
