# pointsman

Part of [marshalyard](https://github.com/marshalyard), a small modular serverless platform.

A small, config-driven [CloudEvents](https://cloudevents.io) router in a single binary: no
Kubernetes, no sidecar.

> **Status: early.** Events are received, stored and delivered, but there is no release or
> published image yet, and it has not run in production anywhere.

```sh
export INGEST_TOKEN=secret AUDIT_TOKEN=secret
cargo run -- check pointsman.example.yaml
cargo run -- run my-config.yaml   # set storage.path to a directory you can write to

curl -i http://localhost:8080/events \
  -H "authorization: Bearer $INGEST_TOKEN" \
  -H 'ce-specversion: 1.0' -H 'ce-id: 1' -H 'ce-source: /shop' -H 'ce-type: order.created' \
  -H 'content-type: application/json' -d '{"total": 5}'
```

## Run it in a container

```sh
docker build -t pointsman .
docker run -p 8080:8080 --stop-timeout 30 \
  -v "$PWD/my-config.yaml:/etc/pointsman/config.yaml:ro" \
  -v pointsman-data:/var/lib/pointsman \
  pointsman
```

- Keep `storage.path` at its default, `/var/lib/pointsman`, and mount a volume there, or events
  are lost with the container.
- It runs as user 65532, which must be able to read the config file.
- Pass the variables your config names with `-e`.
- Stopping can take 25 seconds, so allow more than Docker's default of 10.
- Reload with `docker kill -s HUP <container>`. For `watch_config`, mount the config's directory
  rather than the file, so that a replaced file is seen.

A pointsman is the person who switches the rail points to send each train down the right track.

The full proposal is in [docs/design.md](docs/design.md).

## First version

- Receive CloudEvents over HTTP.
- Filter them on their attributes, such as `type` and `source`.
- Forward them over HTTP to the matching destinations.
- Deliver **at least once**: accept an event only after it is stored in a local queue on disk,
  retry failed deliveries, and keep those that never succeed in a dead-letter file.

**Change the config without restarting:** send `SIGHUP`, or set `server.watch_config: true` to
apply changes to the file as they are saved. A config that is invalid or would strand events is
refused, and the old one stays.

**Watch it:** `/healthz`, `/readyz` and Prometheus `/metrics` are served next to `/events`,
without a token, so limit who can reach that address. `SIGTERM` stops it cleanly.

**Watch the retry settings:** by default an event is given up on after 25 attempts, which span
about an hour. Raise `retry.max_attempts` to ride out longer outages. Events given up on are
written to `dead/<destination>.jsonl`, and nothing replays them yet. These files grow until
`max_disk` is reached unless you set `dead_letter_max_size`, which **discards the oldest** to
stay under it.

A sketch of the configuration (see [pointsman.example.yaml](pointsman.example.yaml)):

```yaml
routes:
  - match: { type: "order.*", source: "/shop" }
    to: [billing]
```

## Later, only if asked for

Message brokers as destinations, a PostgreSQL outbox as a source, and ordering by key. Until
then, **events are delivered in no guaranteed order**.

## Not goals

Storing events for replay, transforming payloads, and workflow orchestration.

## Contributing

A change is two pull requests that link to each other: one here, with its tests and documents, and
one in [marshalyard/docs](https://github.com/marshalyard/docs) that adds an entry to
`src/changes/pointsman.md`. Put the docs link in the description here; CI checks for it.

Using Claude Code is optional. To have it follow these steps, trust the folder, then run once:

```sh
claude plugin install marshalyard@marshalyard --scope project
```

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
