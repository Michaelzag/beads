package dolt

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestRunCreateInTransactionReportsOutcomeWithoutReplay(t *testing.T) {
	lost := &mysql.MySQLError{Number: 2013, Message: "lost connection to MySQL server during query"}
	deadlock := &mysql.MySQLError{Number: 1213, Message: "transaction rolled back"}
	rejected := errors.New("requested edge rejected")
	for _, tc := range []string{"callback failure", "unconfirmed SQL commit", "confirmed rollback", "history failure"} {
		t.Run(tc, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &DoltStore{db: db}
			expectLock := func() {
				mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
				mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(schema.MigrationLockName("beads"), 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
			}
			expectUnlock := func() {
				mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(schema.MigrationLockName("beads")).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
			}
			expectLock()
			mock.ExpectBegin()
			switch tc {
			case "callback failure":
				mock.ExpectRollback()
			case "unconfirmed SQL commit":
				mock.ExpectCommit().WillReturnError(lost)
			case "confirmed rollback":
				mock.ExpectCommit().WillReturnError(deadlock)
				expectUnlock()
				expectLock()
				mock.ExpectBegin()
				mock.ExpectCommit()
				mock.ExpectBegin()
				mock.ExpectExec(`CALL DOLT_ADD\(\?\)`).WithArgs("issues").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(`CALL DOLT_COMMIT`).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectCommit()
			case "history failure":
				mock.ExpectCommit()
				mock.ExpectBegin()
				mock.ExpectExec(`CALL DOLT_ADD\(\?\)`).WithArgs("issues").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(`CALL DOLT_COMMIT`).WillReturnError(deadlock)
				mock.ExpectRollback()
			}
			expectUnlock()
			calls := 0
			outcome, err := store.RunCreateInTransaction(t.Context(), func(tx storage.Transaction) (string, error) {
				calls++
				if tc == "callback failure" {
					return "", rejected
				}
				tx.(*doltTransaction).dirty.MarkDirty("issues")
				return "find-a", nil
			})
			if tc == "confirmed rollback" {
				require.Equal(t, 2, calls)
			} else {
				require.Equal(t, 1, calls)
			}
			require.NoError(t, mock.ExpectationsWereMet())
			switch tc {
			case "callback failure":
				require.ErrorIs(t, err, rejected)
				require.Zero(t, outcome)
			case "unconfirmed SQL commit":
				require.NoError(t, err)
				require.ErrorIs(t, outcome.CommitUncertain, lost)
				require.NoError(t, outcome.HistoryWarning)
			case "confirmed rollback":
				require.NoError(t, err)
				require.Zero(t, outcome)
			case "history failure":
				require.NoError(t, err)
				require.NoError(t, outcome.CommitUncertain)
				require.ErrorIs(t, outcome.HistoryWarning, deadlock)
			}
		})
	}
}

func TestManagedPublicationFailureLeavesChangesUnstaged(t *testing.T) {
	for _, tc := range []struct {
		name    string
		publish func(*DoltStore, context.Context, string) error
	}{
		{"Commit", (*DoltStore).Commit},
		{"doltAddAndCommit", func(store *DoltStore, ctx context.Context, message string) error {
			return store.doltAddAndCommit(ctx, []string{"issues"}, message)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, cleanup := setupTestStore(t)
			defer cleanup()
			ctx, cancel := testContext(t)
			defer cancel()

			const id = "test-publication-rollback"
			require.NoError(t, store.CreateIssue(ctx, &types.Issue{
				ID: id, Title: "original", Status: types.StatusOpen, IssueType: types.TypeTask,
			}, "operator"))
			headBefore, err := store.GetCurrentCommit(ctx)
			require.NoError(t, err)
			_, err = store.db.ExecContext(ctx, "UPDATE issues SET title = 'pending' WHERE id = ?", id)
			require.NoError(t, err)

			// The author is only validated by DOLT_COMMIT, after DOLT_ADD.
			store.committerEmail = ")"
			require.ErrorContains(t, tc.publish(store, ctx, "test: reject publication"), "Author not formatted correctly")

			headAfter, err := store.GetCurrentCommit(ctx)
			require.NoError(t, err)
			require.Equal(t, headBefore, headAfter)
			var title string
			require.NoError(t, store.db.QueryRowContext(ctx,
				"SELECT title FROM issues WHERE id = ?", id).Scan(&title))
			require.Equal(t, "pending", title, "rollback must preserve the original working edit")
			var staged, working int
			require.NoError(t, store.db.QueryRowContext(ctx, `
				SELECT COUNT(CASE WHEN staged THEN 1 END), COUNT(CASE WHEN NOT staged THEN 1 END)
				FROM dolt_status WHERE table_name = 'issues'`).Scan(&staged, &working))
			require.Zero(t, staged, "failure must not leave the table staged")
			require.Equal(t, 1, working)
		})
	}
}
