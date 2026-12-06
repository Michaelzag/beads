package dolt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/steveyegge/beads/internal/storage"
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

// The reader must never own s.mu while first-use credential initialization
// owns the only pool connection and is about to acquire s.mu.
func TestFirstCredentialInitDoesNotDeadlockReader(t *testing.T) {
	locked, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(expected, actual string) error {
		err := sqlmock.QueryMatcherRegexp.Match(expected, actual)
		if err == nil && strings.HasPrefix(actual, "SELECT GET_LOCK") {
			once.Do(func() {
				close(locked)
				<-proceed
			})
		}
		return err
	})))
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	mock.MatchExpectationsInOrder(false)
	s := &DoltStore{db: db, beadsDir: t.TempDir()}
	lock := schema.MigrationLockName("beads")
	for range 2 {
		mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
		mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
		mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
	}
	mock.ExpectQuery(`SELECT name, password_encrypted FROM federation_peers`).WillReturnRows(sqlmock.NewRows([]string{"name", "password_encrypted"}))
	mock.ExpectBegin()
	mock.ExpectExec(`INSERT INTO federation_peers`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	mock.ExpectExec(`CALL DOLT_REMOTE`).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectRollback()

	addDone := make(chan error, 1)
	go func() {
		addDone <- s.AddFederationPeer(t.Context(), &storage.FederationPeer{
			Name: "peer", RemoteURL: "file:///peer", Password: "test-password", Sovereignty: "T2",
		})
	}()
	select {
	case <-locked:
	case <-time.After(3 * time.Second):
		t.Fatal("credential initializer did not reach the fence")
	}
	// On the old path the initializer has not taken the write mutex yet.
	// Force the reader to reach the pool before allowing GET_LOCK to return.
	readerCanEnter := s.mu.TryRLock()
	if readerCanEnter {
		s.mu.RUnlock()
	}
	readCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	readDone := make(chan error, 1)
	go func() {
		readDone <- s.withReadTx(readCtx, func(*sql.Tx) error { return nil })
	}()
	if readerCanEnter {
		for db.Stats().WaitCount == 0 && readCtx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
	}
	close(proceed)
	readErr := <-readDone
	addErr := <-addDone
	require.NoError(t, readErr)
	require.NoError(t, addErr)
	require.NoError(t, mock.ExpectationsWereMet())
}

type pullDeadlineConn struct {
	net.Conn
	readTimeout time.Duration
}

func (c *pullDeadlineConn) SetReadDeadline(deadline time.Time) error {
	c.readTimeout = time.Until(deadline)
	return c.Conn.SetReadDeadline(deadline)
}

func TestPullRoutingUsesOrdinaryPoolBeforeLongTimeout(t *testing.T) {
	for _, peer := range []bool{false, true} {
		name := "main"
		if peer {
			name = "peer"
		}
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			db.SetMaxOpenConns(1)
			const network = "pull_timeout_test"
			var longConn *pullDeadlineConn
			mysql.RegisterDialContext(network, func(context.Context, string) (net.Conn, error) {
				// The long pool is opened only once the ordinary-pool
				// pre-commit and routing queries have completed.
				require.NoError(t, mock.ExpectationsWereMet())
				if peer {
					mock.ExpectQuery("SELECT `table`, num_conflicts FROM dolt_conflicts").
						WillReturnRows(sqlmock.NewRows([]string{"table", "num_conflicts"}))
				}
				client, server := net.Pipe()
				_ = server.Close() // No real server needed to observe the DSN's driver timeout.
				longConn = &pullDeadlineConn{Conn: client}
				return longConn, nil
			})
			defer mysql.DeregisterDialContext(network)
			cfg := mysql.NewConfig()
			cfg.Net = network
			cfg.Addr = "unused"
			cfg.DBName = "beads"
			cfg.ReadTimeout = 10 * time.Second
			s := &DoltStore{db: db, connStr: cfg.FormatDSN(), remote: "origin", branch: "main"}
			lock := schema.MigrationLockName("beads")
			mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
			mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
			mock.ExpectBegin()
			mock.ExpectQuery(`SELECT table_name FROM dolt_status`).WillReturnRows(sqlmock.NewRows([]string{"table_name"}))
			mock.ExpectRollback()
			mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
			mock.ExpectQuery(`SELECT name, url FROM dolt_remotes`).WillReturnRows(sqlmock.NewRows([]string{"name", "url"}).AddRow("origin", "file:///remote"))
			if peer {
				mock.ExpectQuery(`SELECT name, remote_url, username, password_encrypted, sovereignty, last_sync, created_at, updated_at FROM federation_peers WHERE name = \?`).
					WithArgs("origin").WillReturnRows(sqlmock.NewRows([]string{"name", "remote_url", "username", "password_encrypted", "sovereignty", "last_sync", "created_at", "updated_at"}).
					AddRow("origin", "file:///remote", nil, nil, "T2", nil, time.Now(), time.Now()))
				_, err = s.PullFrom(t.Context(), "origin")
			} else {
				mock.ExpectQuery(`SELECT name, url FROM dolt_remotes`).WillReturnRows(sqlmock.NewRows([]string{"name", "url"}).AddRow("origin", "file:///remote"))
				err = s.Pull(t.Context())
			}
			require.Error(t, err, "the synthetic long connection has no server")
			require.NotNil(t, longConn)
			require.InDelta(t, float64(5*time.Minute), float64(longConn.readTimeout), float64(time.Second))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPeerPullLongConnectionFailureInspectsConflicts(t *testing.T) {
	for _, hasConflicts := range []bool{false, true} {
		t.Run(map[bool]string{false: "wrap error", true: "report conflicts"}[hasConflicts], func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			db.SetMaxOpenConns(1)
			const network = "pull_open_failure_test"
			dialErr := errors.New("long connection failed")
			mysql.RegisterDialContext(network, func(context.Context, string) (net.Conn, error) {
				return nil, dialErr
			})
			defer mysql.DeregisterDialContext(network)
			cfg := mysql.NewConfig()
			cfg.Net, cfg.Addr, cfg.DBName = network, "unused", "beads"
			s := &DoltStore{db: db, connStr: cfg.FormatDSN(), readOnly: true, branch: "main"}
			mock.ExpectQuery(`SELECT name, url FROM dolt_remotes`).WillReturnRows(sqlmock.NewRows([]string{"name", "url"}).AddRow("origin", "file:///remote"))
			mock.ExpectQuery(`SELECT name, remote_url, username, password_encrypted, sovereignty, last_sync, created_at, updated_at FROM federation_peers WHERE name = \?`).
				WithArgs("origin").WillReturnRows(sqlmock.NewRows([]string{"name", "remote_url", "username", "password_encrypted", "sovereignty", "last_sync", "created_at", "updated_at"}).
				AddRow("origin", "file:///remote", nil, nil, "T2", nil, time.Now(), time.Now()))
			rows := sqlmock.NewRows([]string{"table", "num_conflicts"})
			if hasConflicts {
				rows.AddRow("issues", 1)
			}
			mock.ExpectQuery("SELECT `table`, num_conflicts FROM dolt_conflicts").WillReturnRows(rows)
			if hasConflicts {
				expectPeerLastSyncFence(mock)
			}
			conflicts, err := s.PullFrom(t.Context(), "origin")
			if hasConflicts {
				require.NoError(t, err)
				require.Equal(t, []storage.Conflict{{Field: "issues"}}, conflicts)
			} else {
				require.ErrorIs(t, err, dialErr)
				require.EqualError(t, err, "failed to pull from peer origin: failed to begin transaction: long connection failed")
				require.Empty(t, conflicts)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func expectPeerLastSyncFence(mock sqlmock.Sqlmock) {
	lock := schema.MigrationLockName("beads")
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE federation_peers SET last_sync = CURRENT_TIMESTAMP WHERE name = \?`).WithArgs("origin").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
}

func TestPullTransferDoesNotReserveOrdinaryPool(t *testing.T) {
	ordinary, ordinaryMock, err := sqlmock.New()
	require.NoError(t, err)
	defer ordinary.Close()
	ordinary.SetMaxOpenConns(1)
	holder, holderMock, err := sqlmock.New()
	require.NoError(t, err)
	defer holder.Close()
	holder.SetMaxOpenConns(1)
	s := &DoltStore{db: ordinary}
	expectCLILease(holderMock)
	ordinaryMock.ExpectQuery("SELECT 1").WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
	require.NoError(t, s.runPullPublication(t.Context(), holder, func(context.Context) error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var one int
		require.NoError(t, ordinary.QueryRowContext(ctx, "SELECT 1").Scan(&one))
		require.Equal(t, 1, one)
		return nil
	}))
	require.NoError(t, ordinaryMock.ExpectationsWereMet())
	require.NoError(t, holderMock.ExpectationsWereMet())
}

func expectCLILease(mock sqlmock.Sqlmock) {
	lock := schema.MigrationLockName("beads")
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
}

func TestCLIPullOrdinaryLeaseReadWaitsThenProgresses(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := &DoltStore{db: db, connStr: "invalid DSN"}
	expectCLILease(mock)
	mock.ExpectQuery("SELECT 1").WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	readDone := make(chan error, 1)
	require.NoError(t, s.withCLIPullPublication(ctx, 0, func(childCtx context.Context) error {
		require.Nil(t, childCtx.Value(publicationScopeKey{}))
		go func() {
			var one int
			readDone <- db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
		}()
		require.Eventually(t, func() bool { return db.Stats().WaitCount == 1 }, time.Second, time.Millisecond)
		select {
		case err := <-readDone:
			t.Fatalf("read completed before child exit: %v", err)
		default:
		}
		return nil
	}))
	require.NoError(t, <-readDone)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCLIPeerPostChildUsesOrdinaryPool(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	dir := t.TempDir()
	// Route through the actual peer CLI path; the fake child reports a conflict.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dolt"), []byte("#!/bin/sh\ncase \"$1\" in\nremote) echo 'origin git://example.invalid/peer';;\npull) exit 1;;\n*) exit 2;;\nesac\n"), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	s := &DoltStore{db: db, dbPath: dir, connStr: "invalid DSN", branch: "main", readOnly: true}
	mock.ExpectQuery(`SELECT name, url FROM dolt_remotes`).WillReturnRows(sqlmock.NewRows([]string{"name", "url"}).AddRow("origin", "git://example.invalid/peer"))
	mock.ExpectQuery(`SELECT name, remote_url, username, password_encrypted, sovereignty, last_sync, created_at, updated_at FROM federation_peers WHERE name = \?`).
		WithArgs("origin").WillReturnRows(sqlmock.NewRows([]string{"name", "remote_url", "username", "password_encrypted", "sovereignty", "last_sync", "created_at", "updated_at"}).
		AddRow("origin", "git://example.invalid/peer", nil, nil, "T2", nil, time.Now(), time.Now()))
	expectCLILease(mock)
	mock.ExpectQuery("SELECT `table`, num_conflicts FROM dolt_conflicts").
		WillReturnRows(sqlmock.NewRows([]string{"table", "num_conflicts"}).AddRow("issues", 1))
	expectPeerLastSyncFence(mock)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conflicts, err := s.PullFrom(ctx, "origin")
	require.NoError(t, err)
	require.Equal(t, []storage.Conflict{{Field: "issues"}}, conflicts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPeerPostPullWriteAcquiresOwnFenceAfterTransferSessionLoss(t *testing.T) {
	ordinary, ordinaryMock, err := sqlmock.New()
	require.NoError(t, err)
	defer ordinary.Close()
	ordinary.SetMaxOpenConns(1)
	long, longMock, err := sqlmock.New()
	require.NoError(t, err)
	defer long.Close()
	s := &DoltStore{db: ordinary}
	lock := schema.MigrationLockName("beads")
	longMock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	longMock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	longMock.ExpectBegin()
	longMock.ExpectExec(`CALL DOLT_PULL\(\?\)`).WithArgs("origin").WillReturnError(driver.ErrBadConn)
	// A connection failure discards the transaction/session. sqlmock may
	// still receive rollback/release attempts, depending on database/sql.
	ctx := t.Context()
	err = s.runPullPublication(ctx, long, func(ctx context.Context) error {
		return s.pullPeerSQL(ctx, "origin")
	})
	require.ErrorIs(t, err, driver.ErrBadConn)
	expectPeerLastSyncFence(ordinaryMock)
	require.NoError(t, s.updatePeerLastSync(ctx, "origin"))
	require.NoError(t, ordinaryMock.ExpectationsWereMet())
	require.NoError(t, longMock.ExpectationsWereMet())
}

func TestMainCLIPullBudgetChargesLookupButNotLeaseOrLockWait(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := &DoltStore{db: db}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	lease, err := db.Conn(ctx)
	require.NoError(t, err)
	defer lease.Close()
	const budget = 200 * time.Millisecond
	const lookupDelay = 50 * time.Millisecond
	const waitDelay = 250 * time.Millisecond
	lock := schema.MigrationLockName("beads")
	mock.ExpectQuery(`SELECT DATABASE\(\)`).WillReturnRows(sqlmock.NewRows([]string{"database"}).AddRow("beads"))
	mock.ExpectQuery(`SELECT GET_LOCK\(\?, \?\)`).WithArgs(lock, 5).
		WillDelayFor(waitDelay).WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(1))
	mock.ExpectQuery(`SELECT RELEASE_LOCK\(\?\)`).WithArgs(lock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
	released := make(chan error, 1)
	go func() {
		for db.Stats().WaitCount == 0 && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(waitDelay)
		released <- lease.Close()
	}()
	var lookupDeadline, acquisitionStart time.Time
	var remainingAtAcquisition time.Duration
	err = runMainCLIPullBudget(ctx, budget, func(ctx context.Context) {
		lookupDeadline, _ = ctx.Deadline()
		time.Sleep(lookupDelay)
	}, func(ctx context.Context, remaining time.Duration, child func(context.Context) error) error {
		acquisitionStart = time.Now()
		remainingAtAcquisition = remaining
		return s.withCLIPullPublication(ctx, remaining, child)
	}, func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.NoError(t, ctx.Err())
		require.LessOrEqual(t, remainingAtAcquisition, budget-lookupDelay)
		require.WithinDuration(t, lookupDeadline, acquisitionStart.Add(remainingAtAcquisition), 25*time.Millisecond)
		require.GreaterOrEqual(t, time.Since(acquisitionStart), 2*waitDelay)
		require.WithinDuration(t, time.Now().Add(remainingAtAcquisition), deadline, 25*time.Millisecond)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, <-released)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMainCLIPullExpiredLookupDoesNotAcquireOrLaunch(t *testing.T) {
	err := runMainCLIPullBudget(t.Context(), 10*time.Millisecond, func(ctx context.Context) {
		<-ctx.Done()
	}, func(context.Context, time.Duration, func(context.Context) error) error {
		t.Fatal("expired lookup must not acquire publication holder")
		return nil
	}, func(ctx context.Context) error {
		cmd := exec.CommandContext(ctx, "/bin/true")
		_, err := cmd.CombinedOutput()
		require.Nil(t, cmd.Process, "expired lookup must not launch child")
		return err
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
