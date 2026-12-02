package dolt

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/steveyegge/beads/internal/storage/issueops"
)

func beginSeatFenceTestTx(t *testing.T, ctx context.Context, store *DoltStore) *sql.Tx {
	t.Helper()
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin seat fence transaction: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func stageSeatFenceTestMetadata(t *testing.T, ctx context.Context, tx *sql.Tx) {
	t.Helper()
	if _, err := tx.ExecContext(ctx, "CALL DOLT_ADD('metadata')"); err != nil {
		t.Fatalf("stage seat fence metadata: %v", err)
	}
}

func commitSeatFenceTestTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "CALL DOLT_COMMIT('-m', 'test: seat fence')"); err != nil {
		return err
	}
	return tx.Commit()
}

func seatFenceTestHead(t *testing.T, ctx context.Context, store *DoltStore) string {
	t.Helper()
	hash, err := store.GetCurrentCommit(ctx)
	if err != nil {
		t.Fatalf("read seat fence HEAD: %v", err)
	}
	return hash
}

func assertSeatFenceTestCommit(t *testing.T, ctx context.Context, store *DoltStore, hash string, want issueops.SeatFence) {
	t.Helper()
	tx := beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	got, err := issueops.ReadSeatFenceAtCommitInTx(ctx, tx, want.SeatID, hash)
	if err != nil || got != want {
		t.Fatalf("seat fence at %s: got (%+v, %v), want %+v", hash, got, err, want)
	}
}

func seatFenceTestRow(t *testing.T, ctx context.Context, tx *sql.Tx, seatID string) string {
	t.Helper()
	var value string
	key := fmt.Sprintf("_seat_fence_v1:%x", sha256.Sum256([]byte(seatID)))
	if err := tx.QueryRowContext(ctx, "SELECT value FROM metadata WHERE `key` = ?", key).Scan(&value); err != nil {
		t.Fatalf("read working seat fence row: %v", err)
	}
	return value
}

func TestSeatFenceAdvance(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-123"

	advance := func(expected, next int64, move string, wantAdvanced bool, wantErr error) string {
		t.Helper()
		before := seatFenceTestHead(t, ctx, store)
		tx := beginSeatFenceTestTx(t, ctx, store)
		defer tx.Rollback()
		advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, seatID, expected, next, move)
		if advanced != wantAdvanced || !errors.Is(err, wantErr) {
			t.Fatalf("advance %d to %d via %q: got (%t, %v), want (%t, %v)", expected, next, move, advanced, err, wantAdvanced, wantErr)
		}
		if advanced {
			stageSeatFenceTestMetadata(t, ctx, tx)
			if err := commitSeatFenceTestTx(ctx, tx); err != nil {
				t.Fatalf("publish advance: %v", err)
			}
		} else if err == nil {
			// Commit the replay's SQL transaction; it should leave no working edit.
			if err := tx.Commit(); err != nil {
				t.Fatalf("finish exact retry: %v", err)
			}
		} else {
			_ = tx.Rollback()
		}
		after := seatFenceTestHead(t, ctx, store)
		if (before != after) != advanced {
			t.Fatalf("unexpected HEAD change for advance %t: %s -> %s", advanced, before, after)
		}
		return after
	}

	mismatch := issueops.ErrSeatFenceEpochMismatch
	advance(1, 2, "missing", false, issueops.ErrSeatFenceUnavailable)
	advance(0, 2, "skip-initial", false, mismatch)
	first := advance(0, 1, "provision", true, nil)
	advance(0, 1, "provision", false, nil)
	advance(0, 1, "other-provision", false, mismatch)
	advance(1, 0, "lower", false, mismatch)
	advance(1, 3, "skip", false, mismatch)
	advance(math.MaxInt64, math.MinInt64, "overflow", false, mismatch)
	advance(1, 2, "provision", false, mismatch)
	second := advance(1, 2, "first-move", true, nil)
	advance(1, 2, "first-move", false, nil)
	advance(1, 2, "wrong-move", false, mismatch)
	advance(0, 1, "provision", false, mismatch)
	advance(2, 3, "provision", false, mismatch)
	wantFirst := issueops.SeatFence{SeatID: seatID, Epoch: 1, MoveID: "provision"}
	wantSecond := issueops.SeatFence{SeatID: seatID, Epoch: 2, MoveID: "first-move"}
	assertSeatFenceTestCommit(t, ctx, store, first, wantFirst)
	assertSeatFenceTestCommit(t, ctx, store, second, wantSecond)
	if head := seatFenceTestHead(t, ctx, store); head != second {
		t.Fatalf("retries or refusals changed HEAD: %s -> %s", second, head)
	}

	tx := beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	before := seatFenceTestRow(t, ctx, tx, seatID)
	if err := issueops.TouchSeatFenceInTx(ctx, tx, seatID, 2); err != nil {
		t.Fatalf("touch current fence: %v", err)
	}
	if after := seatFenceTestRow(t, ctx, tx, seatID); after == before {
		t.Fatal("touch did not write a fresh nonce")
	}
	if fence, err := issueops.ReadSeatFenceAtCommitInTx(ctx, tx, seatID, "HEAD"); !errors.Is(err, issueops.ErrSeatFenceUnavailable) || fence != (issueops.SeatFence{}) {
		t.Fatalf("read via moving ref: got (%+v, %v), want unavailable", fence, err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish current touch: %v", err)
	}
	assertSeatFenceTestCommit(t, ctx, store, seatFenceTestHead(t, ctx, store), wantSecond)
}

func TestSeatFenceTouchLosesToMove(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-456"
	provision := beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, provision, seatID, 0, 1, "provision"); err != nil || !advanced {
		t.Fatalf("provision: got (%t, %v)", advanced, err)
	}
	stageSeatFenceTestMetadata(t, ctx, provision)
	if err := commitSeatFenceTestTx(ctx, provision); err != nil {
		t.Fatalf("commit provision: %v", err)
	}

	move := beginSeatFenceTestTx(t, ctx, store)
	touch := beginSeatFenceTestTx(t, ctx, store)
	base := seatFenceTestRow(t, ctx, move, seatID)
	if got := seatFenceTestRow(t, ctx, touch, seatID); got != base {
		t.Fatal("the two transactions did not start with the same fence")
	}
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, move, seatID, 1, 2, "move"); err != nil || !advanced {
		t.Fatalf("stage move: got (%t, %v)", advanced, err)
	}
	if err := issueops.TouchSeatFenceInTx(ctx, touch, seatID, 1); err != nil {
		t.Fatalf("stage old-epoch touch: %v", err)
	}
	winner, loser := seatFenceTestRow(t, ctx, move, seatID), seatFenceTestRow(t, ctx, touch, seatID)
	if winner == base || loser == base || winner == loser {
		t.Fatal("expected both candidates to write different versions of the fence")
	}
	stageSeatFenceTestMetadata(t, ctx, move)
	stageSeatFenceTestMetadata(t, ctx, touch)
	if err := commitSeatFenceTestTx(ctx, move); err != nil {
		t.Fatalf("publish the move first: %v", err)
	}
	headAfterMove := seatFenceTestHead(t, ctx, store)
	if err := commitSeatFenceTestTx(ctx, touch); !isSerializationError(err) {
		t.Fatalf("publish old-epoch touch: got %v, want serialization conflict", err)
	}
	_ = touch.Rollback()
	if head := seatFenceTestHead(t, ctx, store); head != headAfterMove {
		t.Fatalf("losing transaction moved HEAD: %s -> %s", headAfterMove, head)
	}
	assertSeatFenceTestCommit(t, ctx, store, headAfterMove, issueops.SeatFence{SeatID: seatID, Epoch: 2, MoveID: "move"})

	fresh := beginSeatFenceTestTx(t, ctx, store)
	defer fresh.Rollback()
	if got := seatFenceTestRow(t, ctx, fresh, seatID); got != winner {
		t.Fatal("losing transaction changed the working fence")
	}
	if err := issueops.TouchSeatFenceInTx(ctx, fresh, seatID, 1); !errors.Is(err, issueops.ErrSeatFenceEpochMismatch) {
		t.Fatalf("touch old epoch on a fresh snapshot: got %v, want epoch mismatch", err)
	}
}

func TestSeatFenceRejectsUnpublishedOrCorruptState(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-789"

	oldHead := seatFenceTestHead(t, ctx, store)
	tx := beginSeatFenceTestTx(t, ctx, store)
	if err := issueops.TouchSeatFenceInTx(ctx, tx, seatID, 1); !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("touch missing fence: got %v, want unavailable", err)
	}
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, seatID, 0, 1, "provision"); err != nil || !advanced {
		t.Fatalf("provision: got (%t, %v)", advanced, err)
	}
	if fence, err := issueops.ReadSeatFenceAtCommitInTx(ctx, tx, seatID, oldHead); !errors.Is(err, issueops.ErrSeatFenceUnavailable) || fence != (issueops.SeatFence{}) {
		t.Fatalf("read staged fence at old HEAD: got (%+v, %v), want unavailable", fence, err)
	}
	if err := issueops.TouchSeatFenceInTx(ctx, tx, seatID, 1); !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("touch unpublished fence: got %v, want unavailable", err)
	}
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, seatID, 0, 1, "provision"); advanced || !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("replay unpublished provision: got (%t, %v), want unavailable", advanced, err)
	}
	_ = tx.Rollback()

	corrupt := beginSeatFenceTestTx(t, ctx, store)
	key := fmt.Sprintf("_seat_fence_v1:%x", sha256.Sum256([]byte(seatID)))
	if _, err := corrupt.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", key,
		`{"seat_id":"registered-seat-789","epoch":1,"move_id":"provision","write_id":"invalid"}`); err != nil {
		t.Fatalf("seed corrupt fence: %v", err)
	}
	stageSeatFenceTestMetadata(t, ctx, corrupt)
	if err := commitSeatFenceTestTx(ctx, corrupt); err != nil {
		t.Fatalf("commit corrupt fixture: %v", err)
	}
	hash := seatFenceTestHead(t, ctx, store)
	check := beginSeatFenceTestTx(t, ctx, store)
	defer check.Rollback()
	if err := issueops.TouchSeatFenceInTx(ctx, check, seatID, 1); !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("touch corrupt fence: got %v, want unavailable", err)
	}
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, check, seatID, 0, 1, "provision"); advanced || !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("advance corrupt fence: got (%t, %v), want unavailable", advanced, err)
	}
	if fence, err := issueops.ReadSeatFenceAtCommitInTx(ctx, check, seatID, hash); !errors.Is(err, issueops.ErrSeatFenceUnavailable) || fence != (issueops.SeatFence{}) {
		t.Fatalf("read committed corrupt fence: got (%+v, %v), want unavailable", fence, err)
	}
}

func TestSeatFenceProvision(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-provision"

	apply := func(op func(context.Context, *sql.Tx, string, int64, int64, string) (bool, error),
		expected, target int64, id string, wantWritten bool, wantErr error) string {
		t.Helper()
		before := seatFenceTestHead(t, ctx, store)
		tx := beginSeatFenceTestTx(t, ctx, store)
		defer tx.Rollback()
		written, err := op(ctx, tx, seatID, expected, target, id)
		if written != wantWritten || !errors.Is(err, wantErr) {
			t.Fatalf("fence operation %d to %d via %q: got (%t, %v), want (%t, %v)", expected, target, id, written, err, wantWritten, wantErr)
		}
		switch {
		case written:
			stageSeatFenceTestMetadata(t, ctx, tx)
			if err := commitSeatFenceTestTx(ctx, tx); err != nil {
				t.Fatalf("publish fence operation %q: %v", id, err)
			}
		case err == nil:
			if err := tx.Commit(); err != nil {
				t.Fatalf("finish fence replay %q: %v", id, err)
			}
		default:
			_ = tx.Rollback()
		}
		after := seatFenceTestHead(t, ctx, store)
		if (before != after) != written {
			t.Fatalf("unexpected HEAD change for fence operation %q: %s -> %s", id, before, after)
		}
		return after
	}

	provision := issueops.ProvisionSeatFenceInTx
	move := issueops.AdvanceSeatFenceInTx
	mismatch := issueops.ErrSeatFenceEpochMismatch
	unavailable := issueops.ErrSeatFenceUnavailable
	apply(provision, -1, 4, "negative-expectation", false, mismatch)
	apply(provision, 0, 0, "zero-target", false, mismatch)
	apply(provision, 1, 4, "missing", false, unavailable)
	first := apply(provision, 0, 4, "initialize", true, nil)
	apply(provision, 0, 4, "initialize", false, nil)
	apply(provision, 1, 4, "initialize", false, unavailable) // same ID and target, wrong expected epoch
	apply(provision, 0, 5, "other-initialization", false, mismatch)
	apply(provision, 4, 3, "lower", false, mismatch)
	apply(provision, 4, 4, "equal", false, mismatch)
	apply(provision, 3, 8, "stale-catch-up", false, mismatch)
	apply(provision, 4, 8, "initialize", false, mismatch)
	caughtUp := apply(provision, 4, 8, "catch-up", true, nil)
	apply(provision, 4, 8, "catch-up", false, nil)
	apply(provision, 0, 4, "initialize", false, mismatch)
	apply(move, 8, 9, "initialize", false, mismatch) // historical provisioning ID
	moved := apply(move, 8, 9, "move", true, nil)
	apply(provision, 4, 8, "catch-up", false, mismatch)
	apply(provision, 8, 9, "move", false, unavailable) // exact tuple, wrong kind
	apply(provision, 9, 10, "move", false, mismatch)
	provisioned := apply(provision, 9, 10, "adjacent-catch-up", true, nil)
	apply(move, 9, 10, "adjacent-catch-up", false, unavailable) // exact tuple, wrong kind
	apply(provision, 10, 11, "move", false, mismatch)           // historical move ID
	apply(provision, 10, 11, "catch-up", false, mismatch)       // historical provisioning ID

	assertSeatFenceTestCommit(t, ctx, store, first, issueops.SeatFence{SeatID: seatID, Epoch: 4, MoveID: "initialize"})
	assertSeatFenceTestCommit(t, ctx, store, caughtUp, issueops.SeatFence{SeatID: seatID, Epoch: 8, MoveID: "catch-up"})
	assertSeatFenceTestCommit(t, ctx, store, moved, issueops.SeatFence{SeatID: seatID, Epoch: 9, MoveID: "move"})
	assertSeatFenceTestCommit(t, ctx, store, provisioned, issueops.SeatFence{SeatID: seatID, Epoch: 10, MoveID: "adjacent-catch-up"})
}

func TestReadProvisionedSeatFenceRejectsCorruptBinding(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID, provisionID = "registered-seat-corrupt-provision", "provision"
	want := issueops.SeatFence{SeatID: seatID, Epoch: 4, MoveID: provisionID}
	if got, err := store.ProvisionSeatFence(ctx, seatID, want.Epoch, provisionID); err != nil || got != want {
		t.Fatalf("publish provision: got (%+v, %v), want %+v", got, err, want)
	}
	head := seatFenceTestHead(t, ctx, store)

	// The working-only corruption must not shadow the committed binding.
	key := fmt.Sprintf("_seat_fence_v1:%x", sha256.Sum256([]byte(seatID)))
	bindingKey := fmt.Sprintf("_seat_fence_operation_v1:%x", sha256.Sum256([]byte(key+provisionID)))
	tx := beginSeatFenceTestTx(t, ctx, store)
	const invalid = `{"kind":"provision","expected_epoch":4,"target_epoch":4}`
	if _, err := tx.ExecContext(ctx, "UPDATE metadata SET value = ? WHERE `key` = ?", invalid, bindingKey); err != nil {
		t.Fatalf("corrupt working provision binding: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("persist working-only corruption: %v", err)
	}
	if got := seatFenceTestHead(t, ctx, store); got != head {
		t.Fatalf("corruption fixture changed HEAD: %s -> %s", head, got)
	}
	if got, err := store.ReadProvisionedSeatFence(ctx, seatID, provisionID); err != nil || got != want {
		t.Fatalf("read with corrupt working binding: got (%+v, %v), want %+v", got, err, want)
	}

	// Once corruption is committed, fail closed rather than returning the
	// current fence or falling back to an older version of the binding.
	tx = beginSeatFenceTestTx(t, ctx, store)
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish corrupt provision binding: %v", err)
	}
	if got, err := store.ReadProvisionedSeatFence(ctx, seatID, provisionID); got != (issueops.SeatFence{}) || !errors.Is(err, issueops.ErrSeatFenceUnavailable) {
		t.Fatalf("read corrupt committed binding: got (%+v, %v), want zero fence and unavailable", got, err)
	}
}

func TestSeatFenceProvisionRejectsUnpublishedState(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-unpublished"
	unavailable := issueops.ErrSeatFenceUnavailable

	tx := beginSeatFenceTestTx(t, ctx, store)
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 0, 4, "initialize"); err != nil || !written {
		t.Fatalf("stage initialization: got (%t, %v)", written, err)
	}
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 0, 4, "initialize"); written || !errors.Is(err, unavailable) {
		t.Fatalf("replay working-only initialization: got (%t, %v), want unavailable", written, err)
	}
	_ = tx.Rollback()

	tx = beginSeatFenceTestTx(t, ctx, store)
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 0, 4, "initialize"); err != nil || !written {
		t.Fatalf("stage initialization after rollback: got (%t, %v)", written, err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish initialization: %v", err)
	}
	head := seatFenceTestHead(t, ctx, store)

	tx = beginSeatFenceTestTx(t, ctx, store)
	if err := issueops.TouchSeatFenceInTx(ctx, tx, seatID, 4); err != nil {
		t.Fatalf("stage touch: %v", err)
	}
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 0, 4, "initialize"); written || !errors.Is(err, unavailable) {
		t.Fatalf("replay with dirty nonce: got (%t, %v), want unavailable", written, err)
	}
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 4, 8, "catch-up"); written || !errors.Is(err, unavailable) {
		t.Fatalf("catch up with dirty nonce: got (%t, %v), want unavailable", written, err)
	}
	_ = tx.Rollback()

	tx = beginSeatFenceTestTx(t, ctx, store)
	key := fmt.Sprintf("_seat_fence_v1:%x", sha256.Sum256([]byte(seatID)))
	if _, err := tx.ExecContext(ctx, "DELETE FROM metadata WHERE `key` = ?", key); err != nil {
		t.Fatalf("stage deletion of committed fence: %v", err)
	}
	if written, err := issueops.ProvisionSeatFenceInTx(ctx, tx, seatID, 0, 8, "new-initialization"); written || !errors.Is(err, unavailable) {
		t.Fatalf("initialize over committed-only fence: got (%t, %v), want unavailable", written, err)
	}
	_ = tx.Rollback()
	assertSeatFenceTestCommit(t, ctx, store, head, issueops.SeatFence{SeatID: seatID, Epoch: 4, MoveID: "initialize"})
}

func TestSeatFenceProvisionLosesToNewerMove(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const seatID = "registered-seat-delayed-provision"
	provision := issueops.ProvisionSeatFenceInTx

	initial := beginSeatFenceTestTx(t, ctx, store)
	if written, err := provision(ctx, initial, seatID, 0, 4, "initialize"); err != nil || !written {
		t.Fatalf("stage initialization: got (%t, %v)", written, err)
	}
	stageSeatFenceTestMetadata(t, ctx, initial)
	if err := commitSeatFenceTestTx(ctx, initial); err != nil {
		t.Fatalf("publish initialization: %v", err)
	}

	delayed := beginSeatFenceTestTx(t, ctx, store)
	if written, err := provision(ctx, delayed, seatID, 4, 5, "delayed"); err != nil || !written {
		t.Fatalf("stage delayed provision: got (%t, %v)", written, err)
	}
	stageSeatFenceTestMetadata(t, ctx, delayed)
	for _, expected := range []int64{4, 5} {
		tx := beginSeatFenceTestTx(t, ctx, store)
		id := fmt.Sprintf("move-from-%d", expected)
		if written, err := issueops.AdvanceSeatFenceInTx(ctx, tx, seatID, expected, expected+1, id); err != nil || !written {
			t.Fatalf("stage %s: got (%t, %v)", id, written, err)
		}
		stageSeatFenceTestMetadata(t, ctx, tx)
		if err := commitSeatFenceTestTx(ctx, tx); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}
	head := seatFenceTestHead(t, ctx, store)
	if err := commitSeatFenceTestTx(ctx, delayed); !isSerializationError(err) {
		t.Fatalf("publish delayed provision: got %v, want serialization conflict", err)
	}
	_ = delayed.Rollback()
	if got := seatFenceTestHead(t, ctx, store); got != head {
		t.Fatalf("delayed provision changed HEAD: %s -> %s", head, got)
	}
	assertSeatFenceTestCommit(t, ctx, store, head, issueops.SeatFence{SeatID: seatID, Epoch: 6, MoveID: "move-from-5"})

	fresh := beginSeatFenceTestTx(t, ctx, store)
	defer fresh.Rollback()
	if written, err := provision(ctx, fresh, seatID, 4, 5, "delayed"); written || !errors.Is(err, issueops.ErrSeatFenceEpochMismatch) {
		t.Fatalf("retry delayed provision against newer fence: got (%t, %v), want epoch mismatch", written, err)
	}
}
