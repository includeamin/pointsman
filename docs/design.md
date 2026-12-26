# pointsman design

Status: **in progress**. Milestones 1 to 5 are built. Nothing has been released.

A single binary that receives CloudEvents over HTTP, routes them by their attributes and
delivers them. Where reliability conflicts with speed or footprint, reliability wins.

**Assumes:** up to 10,000 events/s, under 64 KiB each, no ordering, one node with a persistent
disk.

**Guarantees:** an event answered `202` reaches every matched destination or its dead-letter
file, unless the config says to discard it (`on_failure: drop`, or a dead-letter size limit).
Delivery is at least once, so receivers deduplicate on `source` + `id`. Losing the disk loses
events.

## Flow

```
HTTP -> validate -> match -> append to log -> fsync -> 202
                                  |
                   one worker per destination, each with its own
                   cursor, concurrency limit, retries and dead-letter file
```

## Ingest

`POST /events`, CloudEvents 1.0 in binary or structured (JSON) mode, no batches yet. `data` is
never interpreted, and is stored as received.

| Status | When |
|---|---|
| `202` | stored |
| `400` / `401` / `413` | invalid / bad token / too large |
| `404` / `405` / `408` | other path / not `POST` / body not sent within 30 s |
| `422` | no route matched |
| `429` | ingest queue full |
| `503` | disk limit reached or shutting down |

## Routing

- All attributes in `match` must match, exactly or with `*`.
- An event goes to every destination of every matching route, once each.
- A `fallback` route applies only when nothing else matches.
- Destinations are resolved at ingest, so config changes don't reroute accepted events.

## Storage

Append-only segment files.

- Records carry CRC32C checksums. Concurrent writes share one `fsync` (group commit).
- A failed write or `fsync` exits the process: the data may already be lost.
- The first record written after each sync is marked. On recovery, damage with no mark after it
  is in unconfirmed writes: it is cut off, with a warning. Damage with a mark after it, in an
  older segment, or a missing segment stops startup. So disk damage to the newest synced writes
  is cut off too, not reported as corruption.
- Each segment has a random salt in its checksums, so an event's contents can't pose as a record.
- One process at a time: the directory is locked.
- Each destination saves a cursor atomically. A segment is deleted once all cursors pass it.
- `durability: interval` syncs every 100 ms. It is faster, but a power failure can lose
  acknowledged events.

## Delivery

| Result | Action |
|---|---|
| `2xx` | done |
| `408`, `429`, `5xx`, timeout, connection error | retry with backoff and jitter, honouring `Retry-After` |
| anything else (redirects are not followed) | give up |

Giving up, then or after `max_attempts`, means dead-lettering the event, or dropping it with
`on_failure: drop`.

- The wait doubles from `backoff` up to `max_backoff`, then is shortened at random by up to
  half. A longer `Retry-After` is honoured, up to an hour.
- With the defaults, 25 attempts span about an hour (39 to 79 minutes, with the random
  shortening). A longer outage dead-letters events, and nothing replays them yet.
- A waiting event moves to the destination's retry journal, so one failure doesn't pin old
  segments.
- A dead letter is one line of JSON in `dead/<destination>.jsonl`: time, reason, attempts,
  content mode, attributes and the body in base64.
- Retry journals and dead letters count towards `max_disk`.
- `dead_letter_max_size` (per destination or under `defaults`, unset by default)
  limits a destination's dead letters, so one broken receiver can't take the space they all
  share. The letters are kept in two files of up to half the limit each: `<destination>.jsonl`
  and `<destination>.old.jsonl`. When the first is full it replaces the second, **discarding the
  oldest letters**, and the number discarded is logged and counted in `/metrics`. A limit under
  four times `max_event_size` is rejected. A letter bigger than half the limit, which large
  headers can make, gets a file to itself. A limit lowered by a reload takes effect as the files
  turn over. It does not limit the log or retry journals.
- Cursors are saved every 200 ms, so a crash re-sends what was delivered since.
- Startup is refused if a destination with pending events is missing from the config;
  `--drop-removed` starts anyway and dead-letters them.
- HTTPS destinations are checked against the system's certificates, or `SSL_CERT_FILE`.

## Configuration

Everything has a default. Unknown keys stop startup, `pointsman check` validates a file, and
`${NAME}` reads the environment and `${file:/path}` reads a file.

```yaml
server:
  listen: 0.0.0.0:8080
  max_event_size: 64KiB
  auth: { bearer_token: "${INGEST_TOKEN}" }
storage:
  path: /var/lib/pointsman
  max_disk: 2GiB
  durability: fsync          # or: interval
  group_commit_wait: 2ms
defaults:                    # per destination, overridable
  concurrency: 32
  timeout: 5s
  retry: { max_attempts: 25, backoff: 500ms, max_backoff: 5m }
  on_failure: dead_letter    # or: drop
destinations:
  billing: { url: "http://billing:8000/events" }
  audit:
    url: https://audit.internal/events
    concurrency: 4
    headers: { Authorization: "Bearer ${AUDIT_TOKEN}" }
routes:
  - match: { type: "order.*", source: "/shop" }
    to: [billing, audit]
  - match: {}
    to: [audit]
    fallback: true
```

No scripting or transform plugins. Heavy extras become optional build features.

## Reload

`SIGHUP` reloads the config. With `server.watch_config: true`, so does a change to the file,
once it has read the same for a second.

- The new file passes the same validation as `check`, then replaces the old one atomically. If
  it is invalid, the old config stays and the problem is logged, and counted in `/metrics` once
  that exists. Nothing is ever partly applied.
- `server.listen` and `storage`, except `max_disk`, need a restart. A reload that changes them is
  rejected.
- A request is checked against the config it arrived under, and routed by the one current when
  it is stored. Deliveries in progress finish on the old config.
- Accepted events keep their destinations. A changed URL or header applies to those still
  pending, a retry already scheduled keeps its time, and a new destination gets only new events.
- Removing (or renaming) a destination takes two reloads: first remove the routes to it and let
  it drain, then remove it. A reload is rejected if it removes a destination that the current
  routes name, or that has pending events, including ones awaiting retry. Its dead letters stay.
- Only the config file is watched. The environment of a running process can't change, so rotate
  secrets with `${file:...}` and send `SIGHUP`.

## Operating

- `GET /healthz` answers while the process runs. `GET /readyz` is `503` when there may be no room
  on disk for the next event.
- `GET /metrics`, in the Prometheus format: requests by status, delivery attempts by result,
  dead-lettered and dropped events, discarded dead letters, retries pending, records unread, disk used and reloads.
- These three need no token and are served on the same address as `/events`, so limit who can
  reach it.
- On `SIGTERM` or `SIGINT` it stops accepting, finishes requests and deliveries in progress,
  saves cursors and exits. After 25 seconds, or a second signal, it exits anyway, and what was
  unfinished is sent again on the next start.
- The `traceparent` and `tracestate` headers of a request are stored and sent with the event.
  pointsman creates no spans of its own.

## Implementation

Rust, Tokio, hyper, rustls; a static binary with few dependencies. Inbound TLS is left to a
proxy.

The container image holds the binary, built against musl, on a base with only certificates and a
user. It runs without root, is about 9 MB on `x86_64` and uses about 3 MB of memory when idle.
CI builds and tests it on `x86_64` and `aarch64`. Its throughput is not measured.

**Targets:** binary under 10 MB and idle memory under 20 MB, and 10,000
durable 1 KiB events/s on one SSD.

The log alone, without HTTP (`cargo bench --bench log`; 2015 iMac, internal PCIe SSD, macOS,
where each sync is a full flush to the drive; Linux is not yet measured):

| Concurrent writers | 1 | 32 | 256 | 1024 |
|---|---|---|---|---|
| `fsync`, events/s | 80 | 1,900 | 17,200 | 41,000 |
| `fsync`, p99 ms | 18 | 53 | 23 | 47 |
| `interval`, events/s | 31,000 | 76,000 | 129,000 | 75,000 |

Over HTTP on the same machine, clients and server sharing four cores, `fsync`
(`cargo bench --bench http`):

| Clients | 1 | 64 | 256 | 1024 |
|---|---|---|---|---|
| events/s | 69 | 3,900 | 13,000 | 26,500 |
| p99 ms | 21 | 24 | 38 | 79 |

So the durable target needs a couple of hundred requests in flight on this machine. The release
binary is 5.9 MB and uses under 8 MB of memory when idle, with delivery and TLS built in.

A burst of new connections can overflow the listen queue, which the operating system caps
(`somaxconn`, 128 by default on macOS).

**Testing:** kill under load and check nothing acknowledged is lost; corrupt segments; inject
disk errors. Killing a process does not test power loss.

## Milestones

1. Config, validation, matching, `check`, with the config swappable from the start
2. Log, crash tests, first benchmark
3. HTTP ingest
4. Delivery, retries, dead-letter
5. Reload, metrics, shutdown, dead-letter size limit, Docker image

Later, if asked for: dead-letter replay, brokers, a PostgreSQL outbox source,
ordering.

## Why our own log

It needs only append and cursors, while SQLite adds a C dependency and more work per event, and
redb is a general store. Crash recovery is then ours to get right, so storage sits behind an
interface with SQLite as the fallback.
