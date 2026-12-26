#!/usr/bin/env bash
# Starts the image under test next to a broker and checks that it connects,
# does its MQTT work (EXPECT: a regex matched against the broker log) and
# keeps running.
set -euo pipefail
cd "$(dirname "$0")"
: "${IMAGE:?set IMAGE to the image under test}"
source ./expect.sh

project="smoke-$$"
compose() { docker compose -p "$project" "$@"; }
trap 'compose logs --no-color; compose down -v >/dev/null 2>&1' EXIT

compose up -d --quiet-pull
# Consume the whole log so pipefail cannot mistake a SIGPIPE for no match.
for attempt in $(seq 1 30); do
  if compose logs --no-color broker | grep -E "$EXPECT" >/dev/null; then
    break
  fi
  if [[ "$attempt" == 30 ]]; then
    echo "Broker never saw: $EXPECT" >&2
    exit 1
  fi
  sleep 1
done
sleep 3
running="$(docker inspect -f '{{.State.Running}}' "$(compose ps -aq app)")"
[[ "$running" == true ]] || { echo "The app exited" >&2; exit 1; }
echo "Smoke test passed"
