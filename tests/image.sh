#!/usr/bin/env bash
# Checks the container image: builds it, unless one is named, and runs it against a receiver.
set -euo pipefail

cd "$(dirname "$0")/.."
image=${1:-}
if [ -z "$image" ]; then
  image=pointsman:test
  docker build -q -t "$image" . >/dev/null
fi

name=pointsman-test-$$
work=$(mktemp -d)
cleanup() {
  docker rm -f "$name" "$name-receiver" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $1" >&2
  docker logs "$name" >&2 2>&1 || true
  exit 1
}

# The https destination is never sent to; starting with it shows there are trusted certificates.
cat >"$work/config.yaml" <<YAML
storage: { path: /var/lib/pointsman }
destinations:
  a: { url: "http://$name-receiver:9000/" }
  unused: { url: "https://example.com/" }
routes: [{ match: {}, to: [a] }]
YAML
chmod 755 "$work"
chmod 644 "$work/config.yaml"

docker network create "$name" >/dev/null
docker run -d --name "$name-receiver" --network "$name" python:3-alpine python -u -c '
import http.server
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["content-length"]))
        print("received", body.decode())
        self.send_response(200)
        self.send_header("content-length", "0")
        self.end_headers()
    def log_message(self, *args): pass
http.server.ThreadingHTTPServer(("", 9000), Handler).serve_forever()
' >/dev/null

start() {
  docker run -d --name "$name" --network "$name" -p 127.0.0.1::8080 \
    -v "$work/config.yaml:/etc/pointsman/config.yaml:ro" \
    -v "$name:/var/lib/pointsman" "$image" >/dev/null
  url=http://$(docker port "$name" 8080/tcp | head -1)
  for _ in $(seq 50); do
    curl -sf "$url/readyz" >/dev/null 2>&1 && return
    sleep 0.2
  done
  fail "never became ready"
}

received() { docker logs "$name-receiver" 2>&1 | grep -c "^received" || true; }

stop() {
  docker stop -t 30 "$name" >/dev/null
  code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
  [ "$code" = 0 ] || fail "exited with $code when stopped"
  docker rm "$name" >/dev/null
}

start
user=$(docker inspect -f '{{.Config.User}}' "$image")
case "$user" in "" | 0 | 0:* | root*) fail "runs as root" ;; esac

status=$(curl -s -o /dev/null -w '%{http_code}' "$url/events" -H 'ce-specversion: 1.0' \
  -H 'ce-id: 1' -H 'ce-source: /test' -H 'ce-type: t' -d 'hello')
[ "$status" = 202 ] || fail "posting an event answered $status"
for _ in $(seq 50); do
  [ "$(received)" = 1 ] && break
  sleep 0.2
done
[ "$(received)" = 1 ] || fail "the event was not delivered"

# Long enough for the position to be saved.
sleep 1
stop
start
sleep 1
[ "$(received)" = 1 ] || fail "the data was not kept: delivered again after a restart"
curl -sf "$url/metrics" | grep -q '^pointsman_disk_used_bytes [1-9]' || fail "no stored data"
stop

size=$(docker image inspect -f '{{.Size}}' "$image")
echo "OK: $image, $((size / 1000000)) MB, user $user"
