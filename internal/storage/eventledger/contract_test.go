package eventledger_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/steveyegge/beads/internal/storage/eventledger"
)

// The contract fixture is pinned to a disposable local
// dolthub/dolt-sql-server:1.86.5 container and is run only by
// scripts/test-event-ledger.sh, which runs this test binary inside that
// container with DOLT_REFLOG_RECORD_LIMIT set. Ordinary test runs skip it.
// Once opted in, every unmet precondition is fatal.
const (
	contractEnv  = "BEADS_TEST_EVENT_LEDGER"
	contractDolt = "1.86.5"
	ledgerAsOf   = "AS OF '" + eventledger.Branch + "'"
)

var nativeTypeSQL = "('updated','status_changed','reopened','closed','label_added','label_removed','dependency_added','dependency_removed')"

func TestCommittedPublicationLedgerContract(t *testing.T) {
	if os.Getenv(contractEnv) == "" {
		t.Skip("explicitly pinned Docker fixture: run scripts/test-event-ledger.sh")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatalf("event ledger fixture must run inside its disposable Docker container: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	h := &harness{ctx: ctx}
	h.admin = h.open(t, "")
	for deadline := time.Now().Add(60 * time.Second); ; {
		err := h.admin.PingContext(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disposable Dolt server not reachable on 127.0.0.1:3306: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	var version string
	if err := h.admin.QueryRowContext(ctx, "SELECT DOLT_VERSION()").Scan(&version); err != nil || version != contractDolt {
		t.Fatalf("fixture is pinned to Dolt %s, server reports %q (%v)", contractDolt, version, err)
	}

	t.Run("ordinary_committed_additions", h.ordinary)
	t.Run("managed_writer_and_notification", h.managed)
	t.Run("retention_loss_and_retained_intermediate", h.retention)
	t.Run("durable_multibatch_interruption", h.multibatch)
	t.Run("divergent_move_and_first_parent_advance", h.divergence)
	t.Run("large_publication_across_batches", h.largePublication)
	t.Run("missing_source_history", h.missingHistory)
	t.Run("shallow_clone_of_beads_schema", h.shallowBeadsSchema)
	t.Run("maintenance_snapshot_is_not_native", h.maintenanceSnapshot)
	t.Run("proven_table_introduction_is_native", h.introduction)
	t.Run("controlled_gc", h.gc)
	t.Run("supported_restore", h.restore)
}

type harness struct {
	ctx   context.Context
	admin *sql.DB
}

func dsn(database string) string {
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "tcp", "127.0.0.1:3306", database
	cfg.ParseTime = true
	return cfg.FormatDSN()
}

func (h *harness) open(t *testing.T, database string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn(database))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}
