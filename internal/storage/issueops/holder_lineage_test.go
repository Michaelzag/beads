package issueops

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

const (
	healTestID       = "bd-heal"
	healTestAssignee = "seat-blue"
	healTestLineage  = "0f8fad5b-d9cb-469f-a165-70867728950e"
	healTestFresh    = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
)

var (
	healTestRead = regexp.QuoteMeta("SELECT holder_lineage FROM issues WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)")
	healTestDrop = regexp.QuoteMeta("UPDATE issues SET assignee = NULL, updated_at = updated_at WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)" +
		" AND CAST(assignee AS BINARY) = CAST(? AS BINARY)")
	healTestBack = regexp.QuoteMeta("UPDATE issues SET assignee = ?, updated_at = updated_at WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)" +
		" AND assignee IS NULL")
)

// healTestTx is a controlled claim transaction: each expectation supplies the
// lineage the claim reads or the effect of one re-mint step.
func healTestTx(t *testing.T, expect func(sqlmock.Sqlmock)) (*sql.Tx, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectBegin()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	expect(mock)
	return tx, mock
}

func healTestLineageRow(mock sqlmock.Sqlmock, lineage driver.Value) {
	mock.ExpectQuery(healTestRead).WithArgs(healTestID, healTestID).
		WillReturnRows(sqlmock.NewRows([]string{"holder_lineage"}).AddRow(lineage))
}

func healTestRemint(mock sqlmock.Sqlmock) {
	mock.ExpectExec(healTestDrop).WithArgs(healTestID, healTestID, healTestAssignee).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(healTestBack).WithArgs(healTestAssignee, healTestID, healTestID).WillReturnResult(sqlmock.NewResult(0, 1))
}

// TestSettleClaimHolderLineage covers how an acquiring claim records a
// lineage: a valid one is kept, and a missing or invalid one, before or after
// the claim's own update, is healed with a fresh lineage and reported.
func TestSettleClaimHolderLineage(t *testing.T) {
	t.Parallel()
	valid := sql.NullString{String: healTestLineage, Valid: true}
	tests := []struct {
		name     string
		before   sql.NullString
		expect   func(sqlmock.Sqlmock)
		lineage  string
		heal     SeatHolderLineageHeal
		reminted bool
	}{
		{"valid lineage is recorded unchanged", valid, func(m sqlmock.Sqlmock) { healTestLineageRow(m, healTestLineage) },
			healTestLineage, "", false},
		{"claim update minted a missing lineage", sql.NullString{}, func(m sqlmock.Sqlmock) { healTestLineageRow(m, healTestFresh) },
			healTestFresh, SeatHolderLineageHealMissing, false},
		{"claim update minted over an invalid lineage", sql.NullString{String: "not-a-lineage", Valid: true},
			func(m sqlmock.Sqlmock) { healTestLineageRow(m, healTestFresh) }, healTestFresh, SeatHolderLineageHealInvalid, false},
		{"replay without a write re-mints a missing lineage", sql.NullString{}, func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, nil)
			healTestRemint(m)
			healTestLineageRow(m, healTestFresh)
		}, healTestFresh, SeatHolderLineageHealMissing, true},
		{"empty lineage is missing", sql.NullString{Valid: true}, func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, "")
			healTestRemint(m)
			healTestLineageRow(m, healTestFresh)
		}, healTestFresh, SeatHolderLineageHealMissing, true},
		{"invalid lineage the claim kept is re-minted", sql.NullString{String: "0F8FAD5B-D9CB-469F-A165-70867728950E", Valid: true}, func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, "0F8FAD5B-D9CB-469F-A165-70867728950E")
			healTestRemint(m)
			healTestLineageRow(m, healTestFresh)
		}, healTestFresh, SeatHolderLineageHealInvalid, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx, mock := healTestTx(t, tc.expect)
			lineage, heal, reminted, err := settleClaimHolderLineage(context.Background(), tx, healTestID, healTestAssignee, tc.before)
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if lineage != tc.lineage || heal != tc.heal || reminted != tc.reminted {
				t.Fatalf("settle = (%q, %q, %v), want (%q, %q, %v)", lineage, heal, reminted, tc.lineage, tc.heal, tc.reminted)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestSettleClaimHolderLineageRefusals covers the typed refusal when a heal
// cannot end with a valid lineage, and that a failed read is not one.
func TestSettleClaimHolderLineageRefusals(t *testing.T) {
	t.Parallel()
	readFailed := errors.New("read failed")
	tests := []struct {
		name       string
		expect     func(sqlmock.Sqlmock)
		unhealable bool
	}{
		{"re-mint leaves the lineage missing", func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, nil)
			healTestRemint(m)
			healTestLineageRow(m, nil)
		}, true},
		{"re-mint finds the assignee changed", func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, nil)
			m.ExpectExec(healTestDrop).WithArgs(healTestID, healTestID, healTestAssignee).WillReturnResult(sqlmock.NewResult(0, 0))
		}, true},
		{"re-mint write fails", func(m sqlmock.Sqlmock) {
			healTestLineageRow(m, "bad")
			m.ExpectExec(healTestDrop).WillReturnError(errors.New("write failed"))
		}, true},
		{"read fails", func(m sqlmock.Sqlmock) {
			m.ExpectQuery(healTestRead).WillReturnError(readFailed)
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx, mock := healTestTx(t, tc.expect)
			lineage, heal, reminted, err := settleClaimHolderLineage(context.Background(), tx, healTestID, healTestAssignee, sql.NullString{})
			if err == nil || lineage != "" || heal != "" || reminted {
				t.Fatalf("settle = (%q, %q, %v, %v), want an error", lineage, heal, reminted, err)
			}
			if errors.Is(err, ErrHolderLineageUnhealable) != tc.unhealable || errors.Is(err, ErrSeatOperationUnavailable) {
				t.Fatalf("settle error = %v; want unhealable=%v and never unavailable", err, tc.unhealable)
			}
			if !tc.unhealable && !errors.Is(err, readFailed) {
				t.Fatalf("settle error = %v; want the read failure", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestAssigneeUpdateAssignment keeps the stored unassigned spelling only for
// an unassigned write to the issues table.
func TestAssigneeUpdateAssignment(t *testing.T) {
	t.Parallel()
	const plain = "`assignee` = ?"
	const keep = "`assignee` = IF(assignee IS NULL OR CHAR_LENGTH(assignee) = 0, assignee, ?)"
	empty, alice := "", "alice"
	for _, tc := range []struct {
		table string
		value any
		want  string
	}{
		{"issues", "", keep},
		{"issues", nil, keep},
		{"issues", (*string)(nil), keep},
		{"issues", &empty, keep},
		{"issues", "alice", plain},
		{"issues", &alice, plain},
		{"issues", " ", plain},
		{"wisps", "", plain},
		{"wisps", nil, plain},
	} {
		if got := AssigneeUpdateAssignment(tc.table, tc.value); got != tc.want {
			t.Errorf("AssigneeUpdateAssignment(%q, %#v) = %q, want %q", tc.table, tc.value, got, tc.want)
		}
	}
}
