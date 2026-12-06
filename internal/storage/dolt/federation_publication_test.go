package dolt

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/stretchr/testify/require"
)

func TestFilteredPushOneConnectionPublication(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := &DoltStore{db: db, branch: "main"}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	mock.ExpectQuery("SELECT name, url FROM dolt_remotes").WillReturnRows(sqlmock.NewRows([]string{"name", "url"}).AddRow("peer", "file:///peer"))
	mock.ExpectQuery("SELECT name, remote_url, username, password_encrypted, sovereignty, last_sync, created_at, updated_at").WithArgs("peer").WillReturnRows(sqlmock.NewRows([]string{"name", "remote_url", "username", "password_encrypted", "sovereignty", "last_sync", "created_at", "updated_at"}).AddRow("peer", "file:///peer", nil, nil, "", nil, time.Now(), time.Now()))
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(schema.MigrationLockName("beads"), 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectExec(`CALL DOLT_BRANCH\('-Df', \?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_BRANCH\(\?, \?\)`).WithArgs(federationStagingBranch, "main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_CHECKOUT\(\?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT id FROM issues WHERE issue_type = \?`).WithArgs("message").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectCommit()
	mock.ExpectExec(`CALL DOLT_CHECKOUT\(\?\)`).WithArgs("main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_PUSH\(\?, \?\)`).WithArgs("peer", federationStagingBranch+":main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_CHECKOUT\(\?\)`).WithArgs("main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_BRANCH\('-Df', \?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(schema.MigrationLockName("beads")).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
	// The peer timestamp is advisory and only written after the scope releases.
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(schema.MigrationLockName("beads"), 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE federation_peers SET last_sync = CURRENT_TIMESTAMP WHERE name = \?`).WithArgs("peer").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(schema.MigrationLockName("beads")).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))

	require.NoError(t, s.filteredPushToPeer(ctx, "peer", []string{"message"}))
	require.NoError(t, mock.ExpectationsWereMet())
}
