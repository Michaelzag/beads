package protocol

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/configfile"
	"github.com/steveyegge/beads/internal/storage/doltutil"
)

func TestProtocol_CloseAssignedReceiptInterruptDoesNotFlushBatch(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("sending os.Interrupt to a subprocess is not supported on Windows")
	}
	if testDoltPort == 3307 {
		t.Fatalf("refusing to initialize a test database on port %d", testDoltPort)
	}
	w := newWorkspace(t, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", strconv.Itoa(testDoltPort))
	cfg, err := configfile.Load(filepath.Join(w.dir, ".beads"))
	if err != nil || cfg == nil || !cfg.IsDoltServerMode() || cfg.DoltDatabase == "" {
		t.Fatalf("cannot identify disposable workspace database: %v", err)
	}
	dsn := doltutil.ServerDSN{Host: "127.0.0.1", Port: testDoltPort, User: "root", Database: cfg.DoltDatabase}
	db, err := sql.Open("mysql", dsn.String())
	if err != nil {
		t.Fatalf("open Dolt witness client: %v", err)
	}
	defer db.Close()

	const (
		holder   = "receipt-operator"
		original = "Original unrelated issue title"
		pending  = "Unpublished unrelated issue title"
		reason   = "Verified the completed work."
	)
	target := w.create("Assigned receipt target", "--assignee="+holder, "--dolt-auto-commit=on")
	unrelated := w.create(original, "--dolt-auto-commit=on")

	operation := "seat-close:" + strings.Repeat("a", 64)
	receiptKey := "_close_assigned_v1:" + operation
	type witness struct {
		head, workingTitle, headTitle, targetStatus, targetAssignee  string
		unstaged, staged, targetDiffs, workingReceipts, headReceipts int
	}
	readWitness := func() witness {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		var s witness
		for _, q := range []struct {
			sql  string
			dest any
			args []any
		}{
			{"SELECT commit_hash FROM dolt_log LIMIT 1", &s.head, nil},
			{"SELECT title FROM issues WHERE id = ?", &s.workingTitle, []any{unrelated}},
			{"SELECT title FROM issues AS OF 'HEAD' WHERE id = ?", &s.headTitle, []any{unrelated}},
			{"SELECT status FROM issues WHERE id = ?", &s.targetStatus, []any{target}},
			{"SELECT assignee FROM issues WHERE id = ?", &s.targetAssignee, []any{target}},
			{"SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' AND NOT staged", &s.unstaged, nil},
			{"SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' AND staged", &s.staged, nil},
			{"SELECT COUNT(*) FROM dolt_diff('HEAD', 'WORKING', 'issues') WHERE COALESCE(to_id, from_id) = ?", &s.targetDiffs, []any{target}},
			{"SELECT COUNT(*) FROM metadata WHERE `key` = ?", &s.workingReceipts, []any{receiptKey}},
			{"SELECT COUNT(*) FROM metadata AS OF 'HEAD' WHERE `key` = ?", &s.headReceipts, []any{receiptKey}},
		} {
			if err := db.QueryRowContext(ctx, q.sql, q.args...).Scan(q.dest); err != nil {
				t.Fatalf("%s: %v", q.sql, err)
			}
		}
		return s
	}
	clean := readWitness()
	want := witness{head: clean.head, workingTitle: original, headTitle: original, targetStatus: "open", targetAssignee: holder}
	if clean.head == "" || clean != want {
		t.Fatalf("fixture must start with both issues committed and no receipt: got %+v, want %+v", clean, want)
	}

	// Regular DoltStore.UpdateIssue publishes a version commit even when CLI
	// post-run auto-commit is in batch mode. Make a SQL-only working edit on
	// the same session where Dolt transaction commits are disabled.
	editCtx, cancelEdit := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelEdit()
	conn, err := db.Conn(editCtx)
	if err != nil {
		t.Fatalf("pin Dolt fixture connection: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(editCtx, "SET @@session.dolt_transaction_commit = 0"); err != nil {
		t.Fatalf("disable Dolt transaction commits for fixture session: %v", err)
	}
	tx, err := conn.BeginTx(editCtx, nil)
	if err != nil {
		t.Fatalf("begin working-only issue edit: %v", err)
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(editCtx, "UPDATE issues SET title = ? WHERE id = ?", pending, unrelated)
	if err != nil {
		t.Fatalf("write unrelated working title: %v", err)
	}
	if rows, err := result.RowsAffected(); err != nil || rows != 1 {
		t.Fatalf("working title update affected %d rows (%v), want 1", rows, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("persist unrelated edit to Dolt working set: %v", err)
	}

	// Read through a different connection so a session-local edit cannot
	// satisfy the fixture, and anchor HEAD to the pre-edit snapshot.
	before := readWitness()
	want.workingTitle = pending
	want.unstaged = 1
	if before.head == "" || before != want {
		t.Fatalf("fixture must have an unstaged, unpublished unrelated edit and an unchanged target with no receipt: got %+v, want %+v", before, want)
	}

	port, paused := pauseAssignedCloseReceipt(t, receiptKey)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, w.bd, "close-assigned", target, "--json", "--receipt-only", "--dolt-auto-commit=batch", "--operation-id="+operation, "--reason="+reason)
	cmd.Dir = w.dir
	cmd.Env = append(w.env(), "BEADS_DOLT_SERVER_PORT="+strconv.Itoa(port), "BD_JSON_ENVELOPE=1", "BEADS_ACTOR="+holder)
	cmd.WaitDelay = 2 * time.Second
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start close-assigned: %v", err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		defer close(done)
		waitErr = cmd.Wait()
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("timed out reaping close-assigned")
		}
	}()

	select {
	case <-paused:
		// The receipt read runs after the store has opened and the shutdown
		// handler can see it. Do not release the read before signaling.
	case <-done:
		t.Fatalf("close-assigned exited before the receipt read was paused: %v\n%s", waitErr, &output)
	case <-ctx.Done():
		t.Fatal("timed out waiting for close-assigned to reach the receipt read")
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("interrupt close-assigned: %v", err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("interrupted close-assigned did not exit")
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() <= 0 || !strings.Contains(output.String(), "context canceled") {
		t.Fatalf("expected receipt read to be canceled by graceful shutdown: %v\n%s", waitErr, &output)
	}
	if after := readWitness(); after != before {
		t.Fatalf("interrupting a receipt-only read changed Dolt state:\nbefore %+v\n after %+v", before, after)
	}
}

// pauseAssignedCloseReceipt forwards unencrypted, fixture-only MySQL traffic
// without logging any payload. It withholds the receipt command (and therefore
// its result) until the driver closes that connection on cancellation. Other
// connections must stay live so an erroneous shutdown flush can still commit.
func pauseAssignedCloseReceipt(t *testing.T, receiptKey string) (int, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for Dolt receipt barrier: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	paused, done := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		<-done
	})

	const receiptSQL = "SELECT value FROM metadata AS OF 'HEAD' WHERE `key` = "
	prepare := []byte(receiptSQL + "?")
	query := []byte(receiptSQL + "'" + receiptKey + "'")
	upstream := net.JoinHostPort("127.0.0.1", strconv.Itoa(testDoltPort))
	var pauseOnce sync.Once
	go func() {
		defer close(done)
		var workers sync.WaitGroup
		defer workers.Wait()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				defer client.Close()
				server, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp4", upstream)
				if err != nil {
					return
				}
				stop := context.AfterFunc(ctx, func() {
					_ = client.Close()
					_ = server.Close()
				})
				defer stop()
				copied := make(chan struct{})
				go func() {
					defer close(copied)
					_, _ = io.Copy(client, server)
					_ = client.Close()
				}()
				defer func() {
					_ = client.Close()
					_ = server.Close()
					<-copied
				}()

				var header [4]byte
				var packet []byte
				for {
					if _, err := io.ReadFull(client, header[:]); err != nil {
						return
					}
					size := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
					packet = slices.Grow(packet[:0], len(header)+size)[:len(header)+size]
					copy(packet, header[:])
					payload := packet[len(header):]
					if _, err := io.ReadFull(client, payload); err != nil {
						return
					}
					// A new command starts with sequence zero, unlike auth replies.
					const comQuery, comStmtPrepare = 0x03, 0x16
					if header[3] == 0 && len(payload) > 1 &&
						(payload[0] == comQuery && bytes.Equal(payload[1:], query) ||
							payload[0] == comStmtPrepare && bytes.Equal(payload[1:], prepare)) {
						pauseOnce.Do(func() { close(paused) })
						continue
					}
					if _, err := server.Write(packet); err != nil {
						return
					}
				}
			})
		}
	}()
	return listener.Addr().(*net.TCPAddr).Port, paused
}
