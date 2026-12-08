package dolt

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/steveyegge/beads/internal/storage/eventledger"
)

// withEventLedgerPool runs fn on a dedicated single-connection pool with a
// long read timeout. Initial capture of a long history can outlast the main
// pool's 10s read deadline, and ledger sessions never return to that pool.
func (s *DoltStore) withEventLedgerPool(fn func(*sql.DB) error) error {
	cfg, err := mysql.ParseDSN(s.connStr)
	if err != nil {
		return fmt.Errorf("event ledger: parse DSN: %w", err)
	}
	cfg.ReadTimeout = 5 * time.Minute
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return fmt.Errorf("event ledger: open connection: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	return fn(db)
}

// InitEventLedger creates this database's committed event ledger branch, or
// reports the existing one. It never resets an initialized ledger.
func (s *DoltStore) InitEventLedger(ctx context.Context) (st eventledger.Status, err error) {
	err = s.withEventLedgerPool(func(db *sql.DB) error {
		st, err = eventledger.Init(ctx, db, s.database)
		return err
	})
	return st, err
}

// EventLedgerStatus reads the committed ledger head.
func (s *DoltStore) EventLedgerStatus(ctx context.Context) (st eventledger.Status, err error) {
	err = s.withEventLedgerPool(func(db *sql.DB) error {
		st, err = eventledger.ReadStatus(ctx, db, s.database)
		return err
	})
	return st, err
}

// CatchUpEventLedger runs one follower catch-up pass.
func (s *DoltStore) CatchUpEventLedger(ctx context.Context, opts eventledger.Options) (res eventledger.Result, err error) {
	err = s.withEventLedgerPool(func(db *sql.DB) error {
		res, err = eventledger.CatchUp(ctx, db, s.database, opts)
		return err
	})
	return res, err
}

// FollowEventLedger runs the independent source follower until ctx ends.
func (s *DoltStore) FollowEventLedger(ctx context.Context, interval time.Duration, opts eventledger.Options, report func(eventledger.Result, error)) error {
	return s.withEventLedgerPool(func(db *sql.DB) error {
		return eventledger.Follow(ctx, db, s.database, interval, opts, report)
	})
}

// NotifyEventLedger is the managed post-publication accelerator. Call it only
// after the publication lock is released. Its error never changes the
// outcome of the publication that preceded it.
func (s *DoltStore) NotifyEventLedger(ctx context.Context) (eventledger.Result, error) {
	return eventledger.Notify(ctx, s.db, s.database)
}
