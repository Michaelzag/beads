// Package eventprovenance records native storage events, attaching Atlas
// provenance only when the writer can prove it in the same transaction.
package eventprovenance

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"unicode/utf8"
)

const signatureDomain = "atlas-bd-event-provenance:v1\x00"

// Event preserves the native event payload. Nil optional fields are omitted
// in legacy inserts, so the table's native defaults apply.
type Event struct {
	IssueID, Type, Actor        string
	OldValue, NewValue, Comment *string
}

// String returns a pointer to a present event payload value, even if empty.
func String(s string) *string { return &s }

// Runner is the execution capability required by a legacy event insert.
// Attributed inserts additionally require an actual *sql.Tx.
type Runner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Record inserts a native event. Missing or invalid provenance evidence falls
// back to the legacy insert. Once an attributed insert is attempted, its error
// is returned rather than silently retrying without provenance.
func Record(ctx context.Context, runner Runner, table string, evt Event, eligible bool) error {
	if table != "events" && table != "wisp_events" {
		return fmt.Errorf("invalid event table %q", table)
	}
	if tx, ok := runner.(*sql.Tx); ok && table == "events" && eligible {
		if inserted, err := recordAttributed(ctx, tx, evt); inserted {
			return err
		}
	}

	columns := []string{"issue_id", "event_type", "actor"}
	values := []any{evt.IssueID, evt.Type, evt.Actor}
	for _, field := range []struct {
		column string
		value  *string
	}{
		{"old_value", evt.OldValue},
		{"new_value", evt.NewValue},
		{"comment", evt.Comment},
	} {
		if field.value != nil {
			columns = append(columns, field.column)
			values = append(values, *field.value)
		}
	}
	query := "INSERT INTO " + table + " (" + strings.Join(columns, ", ") + ") VALUES (?" + strings.Repeat(", ?", len(values)-1) + ")"
	_, err := runner.ExecContext(ctx, query, values...)
	return err
}

func recordAttributed(ctx context.Context, tx *sql.Tx, evt Event) (bool, error) {
	mapping, ok := parseRepoMap(os.Getenv(mapEnv))
	if !ok {
		return false, nil
	}
	var database string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil || database != mapping.database {
		return false, nil
	}
	labels, err := issueLabels(ctx, tx, evt.IssueID)
	if err != nil {
		return false, nil
	}
	repositoryID := mapping.repositoryID(labels)
	if repositoryID <= 0 {
		return false, nil
	}
	seed, err := os.ReadFile(seedPath)
	if err != nil || len(seed) != ed25519.SeedSize {
		return false, nil
	}

	var eventID, createdAt string
	if err := tx.QueryRowContext(ctx, "SELECT UUID(), DATE_FORMAT(CURRENT_TIMESTAMP,'%Y-%m-%d %H:%i:%s')").Scan(&eventID, &createdAt); err != nil {
		return false, nil
	}
	payload, err := canonicalPayload(database, mapping.projectID, repositoryID, eventID, evt, createdAt)
	if err != nil {
		return false, nil
	}
	signature := ed25519.Sign(ed25519.NewKeyFromSeed(seed), payload)
	// provenance_issue_id preserves the exact issue ID signed above. Native
	// issue_id may later be cascaded by a rename, even before the insertion is
	// first published; provenance_issue_id never changes.
	_, err = tx.ExecContext(ctx, `
		INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at,
		                    repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, eventID, evt.IssueID, evt.Type, evt.Actor, evt.OldValue, evt.NewValue, evt.Comment, createdAt,
		repositoryID, mapping.projectID, version, signature, evt.IssueID)
	return true, err
}

func issueLabels(ctx context.Context, tx *sql.Tx, issueID string) ([]string, error) {
	// Read the stored spelling and filter in Go, avoiding SQL collation rules
	// that might otherwise turn a case-insensitive match into provenance.
	rows, err := tx.QueryContext(ctx, "SELECT label FROM labels WHERE issue_id = ?", issueID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var labels []string
	for rows.Next() {
		var label string
		if err := rows.Scan(&label); err != nil {
			return nil, err
		}
		labels = append(labels, label)
	}
	return labels, rows.Err()
}

func canonicalPayload(database, projectID string, repositoryID int64, eventID string, evt Event, createdAt string) ([]byte, error) {
	// json.Marshal replaces invalid UTF-8 rather than reporting it. Do not sign
	// a representation that could differ from the native event text.
	for _, text := range []string{database, projectID, eventID, evt.IssueID, evt.Type, evt.Actor, createdAt} {
		if !utf8.ValidString(text) {
			return nil, fmt.Errorf("invalid provenance text encoding")
		}
	}
	for _, text := range []*string{evt.OldValue, evt.NewValue, evt.Comment} {
		if text != nil && !utf8.ValidString(*text) {
			return nil, fmt.Errorf("invalid provenance text encoding")
		}
	}
	encoded, err := json.Marshal([]any{database, projectID, repositoryID, version, eventID, evt.IssueID, evt.Type, evt.Actor,
		evt.OldValue, evt.NewValue, evt.Comment, createdAt})
	if err != nil {
		return nil, err
	}
	return append([]byte(signatureDomain), encoded...), nil
}
