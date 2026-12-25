# pointsman

A small, config-driven [CloudEvents](https://cloudevents.io) router in a single binary: no
Kubernetes, no sidecar.

> **Status: early.** Events are received and stored, but **not yet delivered**, so don't use it
> for real traffic.

```sh
export INGEST_TOKEN=secret AUDIT_TOKEN=secret
cargo run -- check pointsman.example.yaml
cargo run -- run my-config.yaml   # set storage.path to a directory you can write to

curl -i http://localhost:8080/events \
  -H "authorization: Bearer $INGEST_TOKEN" \
  -H 'ce-specversion: 1.0' -H 'ce-id: 1' -H 'ce-source: /shop' -H 'ce-type: order.created' \
  -H 'content-type: application/json' -d '{"total": 5}'
```

A pointsman is the person who switches the rail points to send each train down the right track.

The full proposal is in [docs/design.md](docs/design.md).

## First version

- Receive CloudEvents over HTTP.
- Filter them on their attributes, such as `type` and `source`.
- Forward them over HTTP to the matching destinations.
- Deliver **at least once**: accept an event only after it is stored in a local queue on disk,
  retry failed deliveries, and keep those that never succeed in a dead-letter file.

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

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
