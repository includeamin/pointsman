# pointsman

A small, config-driven [CloudEvents](https://cloudevents.io) router in a single binary: no
Kubernetes, no sidecar.

> **Status: early.** Nothing is received or delivered yet. The on-disk event log is written but
> not connected to anything. What you can run is the config check:
> `cargo run -- check pointsman.example.yaml` (with `INGEST_TOKEN` and `AUDIT_TOKEN` set).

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

Message brokers as destinations, and a PostgreSQL outbox as a source.

## Not goals

Storing events for replay, transforming payloads, and workflow orchestration.

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
