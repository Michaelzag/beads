package dolt

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/storage/schema"
)

func TestPublishConfig(t *testing.T) {
	s, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	if err := s.CommitWithConfig(ctx, "fixture"); err != nil {
		t.Fatal(err)
	}
	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := s.db.QueryRowContext(ctx, q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	value := "value"
	for _, key := range []string{"kv.probe", "kv.memory.probe"} {
		if err := s.PublishConfig(ctx, key, &value, "bd: test "+key); err != nil {
			t.Fatal(err)
		}
		if got := count("SELECT COUNT(*) FROM config AS OF 'HEAD' WHERE `key` = ? AND value = ?", key, value); got != 1 {
			t.Fatalf("%s not published: %d", key, got)
		}
		if got := count("SELECT COUNT(*) FROM dolt_status"); got != 0 {
			t.Fatalf("dirty after publish: %d", got)
		}
	}
	for _, staged := range []bool{false, true} {
		if _, err := s.db.ExecContext(ctx, "REPLACE INTO config (`key`, value) VALUES ('unrelated', 'external')"); err != nil {
			t.Fatal(err)
		}
		if staged {
			if _, err := s.db.ExecContext(ctx, "CALL DOLT_ADD('config')"); err != nil {
				t.Fatal(err)
			}
		}
		for _, key := range []string{"kv.refused", "kv.memory.refused"} {
			if err := s.PublishConfig(ctx, key, &value, "bd: refused"); err == nil || !strings.Contains(err.Error(), "pre-existing uncommitted config changes") {
				t.Fatalf("expected refusal, got %v", err)
			}
			if got := count("SELECT COUNT(*) FROM config WHERE `key` = ?", key); got != 0 {
				t.Fatalf("refused write changed own key: %d", got)
			}
		}
		if got := count("SELECT COUNT(*) FROM config AS OF 'HEAD' WHERE `key`='unrelated'"); got != 0 {
			t.Fatalf("unrelated published: %d", got)
		}
		if got := count("SELECT COUNT(*) FROM config WHERE `key`='unrelated'"); got != 1 {
			t.Fatalf("unrelated working row lost: %d", got)
		}
		if got := count("SELECT COUNT(*) FROM dolt_status WHERE table_name='config' AND staged=?", staged); got != 1 {
			t.Fatalf("unrelated staging changed: %d", got)
		}
		if _, err := s.db.ExecContext(ctx, "CALL DOLT_RESET('--hard')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.ExecContext(ctx, "REPLACE INTO config (`key`, value) VALUES ('unrelated', 'external')"); err != nil {
		t.Fatal(err)
	}
	hash, err := s.CommitExplicit(ctx, "explicit config")
	if err != nil || hash == "" {
		t.Fatalf("explicit commit: hash %q, err %v", hash, err)
	}
	if head, err := s.GetCurrentCommit(ctx); err != nil || head != hash {
		t.Fatalf("reported commit %q differs from HEAD %q: %v", hash, head, err)
	}
	if got := count("SELECT COUNT(*) FROM config AS OF 'HEAD' WHERE `key`='unrelated'"); got != 1 {
		t.Fatalf("explicit commit failed to publish config: %d", got)
	}
	if hash, err := s.CommitExplicit(ctx, "clean"); err != nil || hash != "" {
		t.Fatalf("clean commit: hash %q, err %v", hash, err)
	}
	if head, err := s.GetCurrentCommit(ctx); err != nil || head != hash {
		t.Fatalf("clean commit changed HEAD: %q, %v", head, err)
	}
	if err := s.PublishConfig(ctx, "kv.probe", nil, "bd: kv clear probe"); err != nil {
		t.Fatal(err)
	}
	if got := count("SELECT COUNT(*) FROM config AS OF 'HEAD' WHERE `key`='kv.probe'"); got != 0 {
		t.Fatalf("delete not published: %d", got)
	}
}

func TestPublishConfigLockRefusalDoesNotMutate(t *testing.T) {
	s, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	if err := s.CommitWithConfig(ctx, "fixture"); err != nil {
		t.Fatal(err)
	}
	head, err := s.GetCurrentCommit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	unlock, err := schema.AcquirePublicationLock(ctx, holder)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	// Force the waiting caller's earlier deadline while another session
	// owns the fence. It must not begin its mutation or publish anything.
	waitCtx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	value := "never written"
	if err := s.PublishConfig(waitCtx, "kv.blocked", &value, "bd: kv set blocked"); err == nil || !strings.Contains(err.Error(), "publication lock") {
		t.Fatalf("expected publication lock refusal, got %v", err)
	}
	if after, err := s.GetCurrentCommit(ctx); err != nil || after != head {
		t.Fatalf("HEAD changed: %q, %v", after, err)
	}
	var n int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM config WHERE `key`='kv.blocked'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("blocked mutation changed working set: %d, %v", n, err)
	}
}
