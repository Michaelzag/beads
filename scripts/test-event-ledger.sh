#!/usr/bin/env bash
# Runs TestCommittedPublicationLedgerContract against a disposable local
# dolthub/dolt-sql-server:1.86.5 container with no network. The static test
# binary is mounted read-only into the container and runs there, against the
# container's own server. DOLT_REFLOG_RECORD_LIMIT bounds the reflog ring so
# the retention-loss case can evict a capture boundary with ordinary churn.
#
# Usage: scripts/test-event-ledger.sh
set -euo pipefail

IMAGE="dolthub/dolt-sql-server:1.86.5"
TEST_RUN='^TestCommittedPublicationLedgerContract$'
REFLOG_LIMIT=2000

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
GO="${GO:-$(command -v go || echo /usr/local/go/bin/go)}"
BINARY="scratch/eventledger.test"
CONTAINER="beads-event-ledger-$$-$(date -u +%Y%m%dT%H%M%SZ)"

if [[ -e "$BINARY" ]]; then
	echo "refusing to overwrite existing $BINARY" >&2
	exit 1
fi
created_scratch=0
if [[ ! -d scratch ]]; then
	mkdir scratch
	created_scratch=1
fi
started=0
cleanup() {
	if [[ $started -eq 1 ]]; then
		docker rm -f -v "$CONTAINER" >/dev/null 2>&1 || echo "warning: failed to remove container $CONTAINER" >&2
	fi
	rm -f "$BINARY"
	if [[ $created_scratch -eq 1 ]]; then
		rmdir scratch 2>/dev/null || true
	fi
}
trap cleanup EXIT

CGO_ENABLED=0 GOOS=linux GOARCH=amd64 "$GO" test -c -o "$BINARY" ./internal/storage/eventledger

docker run -d --pull=never --name "$CONTAINER" \
	--network none --memory 1g --memory-swap 1g --cpus 2 --oom-score-adj 800 \
	-e DOLT_ROOT_HOST=% -e DOLT_REFLOG_RECORD_LIMIT="$REFLOG_LIMIT" \
	-v "$ROOT/$BINARY:/fixture/eventledger.test:ro" \
	"$IMAGE" >/dev/null
started=1

ready=0
for _ in $(seq 1 240); do
	if [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER")" != "true" ]]; then
		docker logs "$CONTAINER" >&2 || true
		echo "Dolt fixture container exited before it was ready" >&2
		exit 1
	fi
	logs="$(docker logs "$CONTAINER" 2>&1)"
	if [[ "$logs" == *'Ready for connections'* ]]; then
		ready=1
		break
	fi
	sleep 0.5
done
if [[ $ready -ne 1 ]]; then
	docker logs "$CONTAINER" >&2 || true
	echo "Dolt fixture container not ready after 120s" >&2
	exit 1
fi

timeout 1200 docker exec -w /fixture -e BEADS_TEST_EVENT_LEDGER=1 "$CONTAINER" \
	/fixture/eventledger.test -test.run "$TEST_RUN" -test.count=1 -test.v -test.timeout 18m
