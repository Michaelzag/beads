package dolt

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/stretchr/testify/require"
)

type panicPullArg struct{}

func (panicPullArg) Value() (driver.Value, error) { panic("pull argument panic") }

func TestPinnedPullPanicRollsBackBeforeUnlock(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := &DoltStore{db: db, readOnly: true}
	lock := schema.MigrationLockName("beads")
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectBegin()
	mock.ExpectExec(`SET @@dolt_allow_commit_conflicts = 1`).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
	require.PanicsWithValue(t, "pull argument panic", func() {
		_ = s.runPullPublication(context.Background(), db, func(ctx context.Context) error {
			return s.pullWithAutoResolve(ctx, "CALL DOLT_PULL(?)", panicPullArg{})
		})
	})
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPinnedPullPreservesCallerDeadline(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &DoltStore{db: db, readOnly: true}
	lock := schema.MigrationLockName("beads")
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
	require.NoError(t, s.runPullPublication(context.Background(), db, func(ctx context.Context) error {
		_, deadline := ctx.Deadline()
		require.False(t, deadline, "pull scope must not introduce an operation deadline")
		return nil
	}))
	require.NoError(t, mock.ExpectationsWereMet())
}
