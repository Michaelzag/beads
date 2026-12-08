package eventledger

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ErrUnavailable reports that the database has no initialized ledger. A
// missing or uncertain ledger is never silently initialized or reset.
var ErrUnavailable = errors.New("event ledger unavailable")

// Status is the committed ledger state, read from the ledger branch head.
type Status struct {
	Initialized     bool
	LedgerID        string
	Format          int
	ZeroEntryID     string
	ThroughCommit   string
	LastSeq         int64
	LastEntryID     string
	CaptureBoundary string
	HistoryGap      bool
	// PlanItems/PlanPos describe a capture plan committed but not yet
	// completely applied; zero when no plan is pending.
	PlanItems int64
	PlanPos   int64
	// PublicationInProgress: the next plan item is a publication whose
	// native additions are partly committed.
	PublicationInProgress bool
	Head                  string
}

// session is one pinned connection. Its session state (current database,
// named lock) is never returned to the pool: close discards the connection.
type session struct {
	conn     *sql.Conn
	database string
	locked   bool
}

func openSession(ctx context.Context, db *sql.DB, database string) (*session, error) {
	if database == "" || strings.ContainsAny(database, "`/") {
		return nil, fmt.Errorf("event ledger: invalid database name %q", database)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("event ledger: pin connection: %w", err)
	}
	s := &session{conn: conn, database: database}
	if _, err := conn.ExecContext(ctx, "USE `"+database+"`"); err != nil {
		s.close()
		return nil, fmt.Errorf("event ledger: select database: %w", err)
	}
	return s, nil
}

func (s *session) close() {
	if s.locked {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = s.conn.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", LockName(s.database))
		cancel()
	}
	_ = s.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = s.conn.Close()
}

// lock takes the per-database indexer lock, waiting at most wait. It reports
// false, without error, when the lock is held elsewhere.
func (s *session) lock(ctx context.Context, wait time.Duration) (bool, error) {
	var got sql.NullInt64
	if err := s.conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", LockName(s.database), int(wait/time.Second)).Scan(&got); err != nil {
		return false, fmt.Errorf("event ledger: acquire lock: %w", err)
	}
	if !got.Valid {
		return false, fmt.Errorf("event ledger: acquire lock: returned NULL")
	}
	s.locked = got.Int64 == 1
	return s.locked, nil
}

// useLedger switches the session to the ledger branch revision database.
func (s *session) useLedger(ctx context.Context) error {
	_, err := s.conn.ExecContext(ctx, "USE `"+s.database+"/"+Branch+"`")
	return err
}

func (s *session) branchExists(ctx context.Context) (bool, error) {
	var n int
	if err := s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_branches WHERE name = ?", Branch).Scan(&n); err != nil {
		return false, fmt.Errorf("event ledger: list branches: %w", err)
	}
	return n == 1, nil
}

// commit runs DOLT_COMMIT on the current session and returns the new hash.
func commit(ctx context.Context, q querier, message string) (string, error) {
	var hash string
	if err := q.QueryRowContext(ctx, "CALL DOLT_COMMIT('-Am', ?, '--author', ?)", message, author).Scan(&hash); err != nil {
		return "", fmt.Errorf("event ledger: commit %q: %w", message, err)
	}
	return hash, nil
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Init creates the ledger branch with a fresh identity. It is idempotent for
// an initialized ledger and never resets one. A branch left by an interrupted
// Init (still at main's root commit, with a clean working set) is completed;
// any other existing branch of that name is refused untouched.
func Init(ctx context.Context, db *sql.DB, database string) (Status, error) {
	s, err := openSession(ctx, db, database)
	if err != nil {
		return Status{}, err
	}
	defer s.close()
	if ok, err := s.lock(ctx, 30*time.Second); err != nil {
		return Status{}, err
	} else if !ok {
		return Status{}, fmt.Errorf("event ledger: lock busy")
	}
	exists, err := s.branchExists(ctx)
	if err != nil {
		return Status{}, err
	}
	if exists {
		st, err := readStatus(ctx, s.conn)
		if err == nil {
			return st, nil
		}
		if !errors.Is(err, ErrUnavailable) {
			return Status{}, err
		}
		var head string
		if err := s.conn.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", Branch).Scan(&head); err != nil {
			return Status{}, fmt.Errorf("event ledger: read branch head: %w", err)
		}
		root, err := sourceRoot(ctx, s.conn)
		if err != nil {
			return Status{}, err
		}
		if head != root {
			return Status{}, fmt.Errorf("event ledger: branch %s exists but is not an event ledger; refusing to modify it", Branch)
		}
	} else {
		root, err := sourceRoot(ctx, s.conn)
		if err != nil {
			return Status{}, err
		}
		if _, err := s.conn.ExecContext(ctx, "CALL DOLT_BRANCH(?, ?)", Branch, root); err != nil {
			return Status{}, fmt.Errorf("event ledger: create branch: %w", err)
		}
	}
	if err := s.useLedger(ctx); err != nil {
		return Status{}, err
	}
	var dirty int
	if err := s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status").Scan(&dirty); err != nil {
		return Status{}, fmt.Errorf("event ledger: branch status: %w", err)
	}
	if dirty != 0 {
		return Status{}, fmt.Errorf("event ledger: branch %s has uncommitted changes that are not ledger work; refusing to modify it", Branch)
	}
	drops, err := clearStatements(ctx, s.conn)
	if err != nil {
		return Status{}, err
	}
	tx, err := s.conn.BeginTx(ctx, nil)
	if err != nil {
		return Status{}, err
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range drops {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return Status{}, fmt.Errorf("event ledger: clear inherited schema (%s): %w", stmt, err)
		}
	}
	for _, stmt := range append(statements(readFacingSchema), statements(privateSchema)...) {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return Status{}, fmt.Errorf("event ledger: create schema: %w", err)
		}
	}
	zero := uuid.NewString()
	for _, stmt := range []struct {
		q    string
		args []any
	}{
		{"INSERT INTO ledger_meta (id, ledger_id, format, zero_entry_id) VALUES (1, ?, ?, ?)", []any{uuid.NewString(), Format, zero}},
		{"INSERT INTO ledger_checkpoint (id, through_commit, last_seq, last_entry_id, capture_boundary, history_gap) VALUES (1, NULL, 0, ?, NULL, FALSE)", []any{zero}},
		{"INSERT INTO ledger_capture (id, boundary_count, plan_count, plan_items, plan_pos, last_ordinal) VALUES (1, 0, 0, 0, 0, 0)", nil},
	} {
		if _, err := tx.ExecContext(ctx, stmt.q, stmt.args...); err != nil {
			return Status{}, fmt.Errorf("event ledger: seed: %w", err)
		}
	}
	if _, err := commit(ctx, tx, "event ledger: initialize"); err != nil {
		return Status{}, err
	}
	if err := tx.Commit(); err != nil {
		return Status{}, fmt.Errorf("event ledger: initialize: %w", err)
	}
	return readStatus(ctx, s.conn)
}

// ReadStatus reads the committed ledger head.
func ReadStatus(ctx context.Context, db *sql.DB, database string) (Status, error) {
	s, err := openSession(ctx, db, database)
	if err != nil {
		return Status{}, err
	}
	defer s.close()
	exists, err := s.branchExists(ctx)
	if err != nil || !exists {
		return Status{}, err
	}
	return readStatus(ctx, s.conn)
}

// readStatus reads every value AS OF the committed branch head, never a
// working set. It returns ErrUnavailable unless that head is a supported
// ledger: all six ledger tables with every column the producer uses, the
// singleton rows, a supported format and UUID identity, and a checkpoint
// whose last entry is the committed entry at last_seq.
func readStatus(ctx context.Context, q querier) (Status, error) {
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", Branch).Scan(&head); err != nil {
		return Status{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	if err := validHash(head); err != nil {
		return Status{}, err
	}
	tables, err := tablesAsOf(ctx, q, head)
	if err != nil {
		return Status{}, err
	}
	for table, cols := range requiredColumns {
		if !tables[table] {
			return Status{}, fmt.Errorf("%w: branch %s has no %s", ErrUnavailable, Branch, table)
		}
		rows, err := q.QueryContext(ctx, fmt.Sprintf("SELECT %s FROM %s AS OF '%s' LIMIT 0", cols, table, head))
		if err != nil {
			return Status{}, fmt.Errorf("%w: %s lacks ledger columns: %v", ErrUnavailable, table, err)
		}
		_ = rows.Close()
	}
	st := Status{Initialized: true, Head: head}
	var through, boundary, planBoundary sql.NullString
	err = q.QueryRowContext(ctx, fmt.Sprintf(`SELECT m.ledger_id, m.format, m.zero_entry_id,
  c.through_commit, c.last_seq, c.last_entry_id, c.capture_boundary, c.history_gap,
  p.plan_boundary, p.plan_items, p.plan_pos, p.pub_ordinal IS NOT NULL
FROM ledger_meta AS OF '%[1]s' AS m, ledger_checkpoint AS OF '%[1]s' AS c, ledger_capture AS OF '%[1]s' AS p
WHERE m.id = 1 AND c.id = 1 AND p.id = 1`, head)).Scan(&st.LedgerID, &st.Format, &st.ZeroEntryID,
		&through, &st.LastSeq, &st.LastEntryID, &boundary, &st.HistoryGap,
		&planBoundary, &st.PlanItems, &st.PlanPos, &st.PublicationInProgress)
	if err != nil {
		return Status{}, fmt.Errorf("%w: read committed ledger state: %v", ErrUnavailable, err)
	}
	if st.Format != Format {
		return Status{}, fmt.Errorf("%w: unsupported ledger format %d", ErrUnavailable, st.Format)
	}
	if uuid.Validate(st.LedgerID) != nil || uuid.Validate(st.ZeroEntryID) != nil {
		return Status{}, fmt.Errorf("%w: ledger identity is not a UUID", ErrUnavailable)
	}
	want := st.ZeroEntryID
	if st.LastSeq > 0 {
		if err := q.QueryRowContext(ctx, fmt.Sprintf("SELECT entry_id FROM ledger_events AS OF '%s' WHERE seq = ?", head), st.LastSeq).Scan(&want); err != nil {
			return Status{}, fmt.Errorf("%w: checkpoint entry %d unreadable: %v", ErrUnavailable, st.LastSeq, err)
		}
	}
	if st.LastEntryID != want {
		return Status{}, fmt.Errorf("%w: checkpoint entry %s is not the committed entry at seq %d", ErrUnavailable, st.LastEntryID, st.LastSeq)
	}
	st.ThroughCommit, st.CaptureBoundary = through.String, boundary.String
	if !planBoundary.Valid {
		st.PlanItems, st.PlanPos = 0, 0
	}
	return st, nil
}

// clearStatements orders the DROP statements that empty the branch of the
// schema it inherited from its base commit (in a shallow clone, the real
// Beads tables): views first, then each table only after every table whose
// foreign keys reference it, so foreign key checks stay on. Triggers go with
// their tables. A foreign key cycle between tables is refused.
func clearStatements(ctx context.Context, q querier) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SHOW FULL TABLES")
	if err != nil {
		return nil, fmt.Errorf("event ledger: list tables: %w", err)
	}
	var views, tables []string
	for rows.Next() {
		var name, kind string
		if err := rows.Scan(&name, &kind); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if kind == "VIEW" {
			views = append(views, name)
		} else {
			tables = append(tables, name)
		}
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// referencedBy[t] = tables (other than t) whose foreign keys reference t.
	referencedBy := map[string]map[string]bool{}
	fks, err := q.QueryContext(ctx, `SELECT TABLE_NAME, REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA = DATABASE() AND REFERENCED_TABLE_NAME IS NOT NULL`)
	if err != nil {
		return nil, fmt.Errorf("event ledger: list foreign keys: %w", err)
	}
	for fks.Next() {
		var child, parent string
		if err := fks.Scan(&child, &parent); err != nil {
			_ = fks.Close()
			return nil, err
		}
		if child == parent {
			continue
		}
		if referencedBy[parent] == nil {
			referencedBy[parent] = map[string]bool{}
		}
		referencedBy[parent][child] = true
	}
	_ = fks.Close()
	if err := fks.Err(); err != nil {
		return nil, err
	}
	var out []string
	for _, v := range views {
		out = append(out, "DROP VIEW `"+v+"`")
	}
	dropped := map[string]bool{}
	for len(dropped) < len(tables) {
		progress := false
		for _, t := range tables {
			if dropped[t] {
				continue
			}
			ready := true
			for child := range referencedBy[t] {
				if !dropped[child] {
					ready = false
					break
				}
			}
			if ready {
				out = append(out, "DROP TABLE `"+t+"`")
				dropped[t], progress = true, true
			}
		}
		if !progress {
			return nil, fmt.Errorf("event ledger: inherited tables have a foreign key cycle; refusing to clear branch %s", Branch)
		}
	}
	return out, nil
}

// tablesAsOf lists the tables of one immutable revision. A query failure is
// never treated as an empty schema.
func tablesAsOf(ctx context.Context, q querier, hash string) (map[string]bool, error) {
	if err := validHash(hash); err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, "SHOW TABLES AS OF '"+hash+"'")
	if err != nil {
		return nil, fmt.Errorf("event ledger: tables at %s: %w", hash, err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		out[t] = true
	}
	return out, rows.Err()
}

// commitParents returns a commit's parents, first parent first.
func commitParents(ctx context.Context, q querier, hash string) ([]string, error) {
	if err := validHash(hash); err != nil {
		return nil, err
	}
	var parents string
	if err := q.QueryRowContext(ctx, "SELECT parents FROM dolt_log('"+hash+"', '--parents') LIMIT 1").Scan(&parents); err != nil {
		return nil, fmt.Errorf("event ledger: parents of %s: %w", hash, err)
	}
	return splitParents(parents), nil
}

func splitParents(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// sourceRoot is the commit the ledger branch starts from: main's parentless
// root, or in a shallow clone the oldest available commit of main's history.
// Init replaces every table on the branch, so it shares no content with main.
func sourceRoot(ctx context.Context, q querier) (string, error) {
	rows, err := q.QueryContext(ctx, "SELECT commit_hash, parents FROM dolt_log('"+SourceBranch+"', '--parents')")
	if err != nil {
		return "", fmt.Errorf("event ledger: read %s history: %w", SourceBranch, err)
	}
	defer rows.Close()
	root, oldest := "", ""
	for rows.Next() {
		var h, parents string
		if err := rows.Scan(&h, &parents); err != nil {
			return "", err
		}
		oldest = h
		if len(splitParents(parents)) == 0 {
			root = h
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if root == "" {
		root = oldest
	}
	if root == "" {
		return "", fmt.Errorf("event ledger: %s has no history", SourceBranch)
	}
	return root, nil
}

// commitExists distinguishes a missing commit object from other failures.
func commitExists(ctx context.Context, q querier, hash string) (bool, error) {
	var n int
	if err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_commits WHERE commit_hash = ?", hash).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}
