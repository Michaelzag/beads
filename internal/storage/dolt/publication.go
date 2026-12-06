package dolt

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/schema"
)

// publicationScope pins a session from before the first write transaction
// until all of that operation's working-set and history transactions finish.
// Nested helpers reuse the same connection, never re-acquire the named lock.
type publicationScope struct {
	store *DoltStore
	conn  *sql.Conn
}

type publicationScopeKey struct{}

// publicationLockError distinguishes a fail-closed refusal from an error
// returned by the pull itself (which may be reported as merge conflicts).
type publicationLockError struct{ error }

func (e publicationLockError) Unwrap() error { return e.error }

func (s *DoltStore) lockPublication(ctx context.Context) (context.Context, func(), error) {
	if scope, ok := ctx.Value(publicationScopeKey{}).(publicationScope); ok && scope.store == s {
		return ctx, func() {}, nil
	}
	return s.lockPublicationOnDB(ctx, s.db)
}

// lockPublicationOnDB also supports the one-shot long-timeout pull pool.
func (s *DoltStore) lockPublicationOnDB(ctx context.Context, db *sql.DB) (context.Context, func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return ctx, nil, fmt.Errorf("pin publication connection: %w", err)
	}
	return s.lockPublicationOnConn(ctx, conn)
}

// lockPublicationOnConn takes ownership of conn, including on error.
func (s *DoltStore) lockPublicationOnConn(ctx context.Context, conn *sql.Conn) (context.Context, func(), error) {
	unlock, err := schema.AcquirePublicationLock(ctx, conn)
	if err != nil {
		_ = conn.Close()
		return ctx, nil, publicationLockError{err}
	}
	return context.WithValue(ctx, publicationScopeKey{}, publicationScope{s, conn}), func() {
		unlock()
		_ = conn.Close()
	}, nil
}

func (s *DoltStore) beginPublicationTx(ctx context.Context) (*sql.Tx, func(), error) {
	ctx, unlock, err := s.lockPublication(ctx)
	if err != nil {
		return nil, nil, err
	}
	conn := ctx.Value(publicationScopeKey{}).(publicationScope).conn
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		unlock()
		return nil, nil, err
	}
	return tx, func() {
		_ = tx.Rollback()
		unlock()
	}, nil
}

// MergeWithStrategy keeps merge, resolution, and the resolution commit on
// the same session. An unresolved merge retains the existing conflict report.
func (s *DoltStore) MergeWithStrategy(ctx context.Context, branch, strategy string) ([]storage.Conflict, error) {
	ctx, unlock, err := s.lockPublication(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	conflicts, err := s.Merge(ctx, branch)
	if err != nil || len(conflicts) == 0 || strategy == "" {
		return conflicts, err
	}
	for _, conflict := range conflicts {
		table := conflict.Field
		if table == "" {
			table = "issues"
		}
		if err := s.ResolveConflicts(ctx, table, strategy); err != nil {
			return conflicts, fmt.Errorf("resolve conflicts: %w", err)
		}
	}
	return conflicts, s.Commit(ctx, fmt.Sprintf("Resolve conflicts from %s using %s strategy", branch, strategy))
}
