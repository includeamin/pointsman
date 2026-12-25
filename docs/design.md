# pointsman design

Status: **proposed**. Nothing here is implemented yet.

pointsman receives CloudEvents over HTTP, decides where each one goes from its attributes, and
delivers it, in a single binary with one config file.

## Goals

High throughput and concurrency, a small footprint, reliable delivery and a lot of
configurability, in that order only where they do not conflict. Where they do, **reliability
wins**.

## Assumptions

These are working assumptions. Changing one changes the design.

| Assumption | Value |
|---|---|
| Load | up to 10,000 events per second |
| Event size | under 64 KiB |
| Ordering | not required |
| Deployment | one node with a persistent disk |

## Guarantees

- **At least once.** An event that is answered `202 Accepted` is delivered to every destination
  it matched, or ends up in that destination's dead-letter file.
- **Duplicates happen**, after a crash or a sender's retry. Receivers deduplicate on `source`
  plus `id`.
- **No ordering**, not even per source.
- **One node.** Events survive a crash or restart, not the loss of the disk. There is no
  replication.

## Data flow

```
HTTP in -> validate -> match routes -> append to log -> fsync -> 202
                                            |
                          +-----------------+-----------------+
                       worker A          worker B          worker C
                    cursor, limit,     cursor, limit,    cursor, limit,
                    retries, DLQ       retries, DLQ      retries, DLQ
```

## Ingest

- CloudEvents 1.0 over HTTP, in binary and structured mode. Batched mode is not in the first
  version.
- Required attributes (`specversion`, `id`, `source`, `type`) are checked. `data` is never
  parsed: binary mode passes the body through, and structured mode reads the envelope only.
- Responses:

| Case | Status |
|---|---|
| Stored | `202` |
| Not a valid CloudEvent | `400` |
| Missing or wrong token | `401` |
| Too large | `413` |
| No route matched | `422` |
| Ingest queue full | `429` with `Retry-After` |
| Disk limit reached or shutting down | `503` with `Retry-After` |

An unmatched event is rejected, not silently dropped. A fallback route accepts everything else.

## Routing

- A route's `match` lists attributes. All of them must match. Extension attributes work too.
- A value matches exactly, or with `*` wildcards.
- An event goes to the union of the destinations of all matching routes, once each.
- A route marked `fallback` applies only when no other route matches.
- Routes are compiled at startup and **resolved at ingest**: the destinations are stored with
  the event, so a later config change does not reroute events already accepted.

## Storage

An append-only log in numbered segment files.

- **Record:** length, CRC32C, destination names, CloudEvents attributes, content mode, body.
- **Group commit:** one writer task takes whatever is waiting (for at most
  `group_commit_wait`), appends it, calls `fsync` once and then answers all of those requests.
- **New segments** also `fsync` the directory.
- **If `fsync` or a write fails, the process exits.** After a failed `fsync` the kernel may have
  dropped the data, so retrying could acknowledge events that were never stored.
- **Recovery:** a bad record at the end of the newest segment is a torn write; it was never
  acknowledged, so it is cut off. A bad record anywhere else is corruption, and pointsman
  refuses to start rather than skip events silently.
- **Cursors:** each destination records how far it has got, saved periodically by writing a
  temporary file and renaming it. After a crash, the events since the last save are sent again.
- **Cleanup:** a segment is deleted once every destination's cursor has passed it.

With `durability: interval`, `fsync` runs on a timer instead. A process crash still loses
nothing, but a power failure can lose events already acknowledged.

## Delivery

- Each destination has its own worker and concurrency limit, so a slow one only falls behind on
  disk.
- An event is sent in the mode it arrived in. Redirects are not followed.

| Result | Action |
|---|---|
| `2xx` | done |
| `408`, `429`, `5xx`, timeout, connection error | retry with exponential backoff and jitter, honouring `Retry-After` |
| any other status | dead-letter at once |

- An event waiting for a retry moves to the destination's **retry file**, so the cursor can
  advance and one failing event does not keep old segments alive.
- After `max_attempts` it goes to the **dead-letter file** (or is dropped, if configured).
  Retry and dead-letter files count towards `max_disk`.
- A destination removed from the config has its pending events moved to its dead-letter file at
  startup.

Note that a destination that is down for longer than the retry policy allows sends its backlog
to the dead-letter file. Tools to inspect and replay it are a later milestone.

## Configuration

Everything has a default, so a minimal file is a destination and a route. Unknown keys and
invalid values stop startup, and `pointsman check <file>` does the same without starting.
`${NAME}` is replaced from the environment; an unset variable is an error.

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

defaults:                    # every destination inherits these
  concurrency: 32
  timeout: 5s
  retry: { max_attempts: 10, backoff: 500ms, max_backoff: 5m }
  on_failure: dead_letter    # or: drop

destinations:
  billing:
    url: http://billing:8000/events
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

There are no scripts or transform plugins. Optional heavy parts, such as brokers, will be build
features that the default binary leaves out.

## Operations

- `/healthz` (process is up), `/readyz` (accepting events) and `/metrics` (Prometheus):
  accepted, rejected, delivered, retried and dead-lettered counts, backlog per destination and
  disk used.
- On `SIGTERM`: stop accepting, wait up to a timeout for requests in flight, save cursors.
- Inbound TLS is left to a proxy in the first version. Outbound `https` uses rustls.

## Implementation

Rust, Tokio and hyper, few dependencies, a static binary in a near-empty image. Release builds
use LTO and strip symbols.

## Targets

These are targets to measure, not results.

| Measure | Target |
|---|---|
| Binary size | under 10 MB |
| Idle memory | under 20 MB |
| Throughput, 1 KiB events, `durability: fsync`, one SSD | 10,000 events per second |

## Testing

- Kill the process at random points under load, then check every acknowledged event arrives.
- Truncate and corrupt segment files, and check recovery behaves as above.
- Inject disk-full and write errors.
- Run benchmarks from the first milestone that stores events.

## Milestones

1. Config, validation, matching and `pointsman check`.
2. The log: append, group commit, recovery, with the crash tests and first benchmark.
3. HTTP ingest.
4. Delivery, cursors, retries and dead-letter.
5. Metrics, health, shutdown, Docker image.

Later, only if asked for: dead-letter replay, route reload without restart, a JSON Schema for
the config, broker destinations, a PostgreSQL outbox source, ordering by key.

## Alternatives considered

- **SQLite** for storage: very well proven, but a C dependency and more work per event than an
  append and a cursor need.
- **redb:** pure Rust, but a general key-value store where only a log is needed.

The cost of our own log is that crash recovery is ours to get right. If the crash tests show we
cannot, switching to SQLite is the fallback, so storage sits behind a small interface.
