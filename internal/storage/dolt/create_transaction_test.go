package dolt

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/steveyegge/beads/internal/storage"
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
			mock.ExpectBegin()
			switch tc {
			case "callback failure":
				mock.ExpectRollback()
			case "unconfirmed SQL commit":
				mock.ExpectCommit().WillReturnError(lost)
			case "confirmed rollback":
				mock.ExpectCommit().WillReturnError(deadlock)
				mock.ExpectBegin()
				mock.ExpectCommit()
				mock.ExpectExec(`CALL DOLT_ADD\(\?\)`).WithArgs("issues").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(`CALL DOLT_COMMIT`).WillReturnResult(sqlmock.NewResult(0, 0))
			case "history failure":
				mock.ExpectCommit()
				mock.ExpectExec(`CALL DOLT_ADD\(\?\)`).WithArgs("issues").WillReturnError(deadlock)
			}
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
