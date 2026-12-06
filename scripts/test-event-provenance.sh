#!/usr/bin/env bash
# Runs TestEventProvenanceNativeWritersOnDolt against a disposable local
# dolthub/dolt-sql-server:1.86.5 container with no network. The static test
# binary is mounted read-only into the container and runs there twice: first
# with the fixed seed path absent, then with a disposable 32-byte seed streamed
# into the container only. The seed is never written to the host or printed.
#
# Usage: scripts/test-event-provenance.sh
set -euo pipefail

IMAGE="dolthub/dolt-sql-server:1.86.5"
SEED_DIR="/run/atlas/repo-provenance"
SEED_PATH="$SEED_DIR/signing.seed"
TEST_RUN='^TestEventProvenanceNativeWritersOnDolt$'

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
GO="${GO:-$(command -v go || echo /usr/local/go/bin/go)}"
BINARY="scratch/issueops.test"
CONTAINER="beads-event-provenance-$$-$(date -u +%Y%m%dT%H%M%SZ)"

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

CGO_ENABLED=0 GOOS=linux GOARCH=amd64 "$GO" test -c -o "$BINARY" ./internal/storage/issueops

docker run -d --pull=never --name "$CONTAINER" \
	--network none --memory 512m --memory-swap 512m --cpus 1 --oom-score-adj 800 \
	-e DOLT_ROOT_HOST=% \
	-v "$ROOT/$BINARY:/fixture/issueops.test:ro" \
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

run_mode() {
	timeout 300 docker exec -w /fixture -e "BEADS_TEST_EVENT_PROVENANCE=$1" "$CONTAINER" \
		/fixture/issueops.test -test.run "$TEST_RUN" -test.count=1 -test.v
}

# Missing key first: the fixed seed path must not exist in the container yet.
run_mode missing-key

docker exec "$CONTAINER" sh -c "umask 077 && mkdir -p '$SEED_DIR'"
head -c 32 /dev/urandom | docker exec -i "$CONTAINER" sh -c "umask 077 && cat > '$SEED_PATH'"
[[ "$(docker exec "$CONTAINER" stat -c %s "$SEED_PATH")" == 32 ]] || {
	echo "failed to provision a 32-byte seed in the fixture container" >&2
	exit 1
}

run_mode present-key
