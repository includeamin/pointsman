# pointsman

A small, config-driven [CloudEvents](https://cloudevents.io) router in a single binary: no
Kubernetes, no sidecar.

> **Status: planning.** Nothing is routed yet. This repository holds the plan and a skeleton.

A pointsman is the person who switches the rail points to send each train down the right track.

The full proposal is in [docs/design.md](docs/design.md).

## First version

- Receive CloudEvents over HTTP.
- Filter them on their attributes, such as `type` and `source`.
- Forward them over HTTP to the matching destinations.
- Deliver **at least once**: accept an event only after it is stored in a local queue on disk,
  retry failed deliveries, and keep those that never succeed in a dead-letter file.

A sketch of the configuration (not implemented, and likely to change):

```yaml
routes:
  - match: { type: "order.*", source: "/shop" }
    to: http://billing:8000/events
```

## Later, only if asked for

Message brokers as destinations, and a PostgreSQL outbox as a source.

## Not goals

Storing events for replay, transforming payloads, and workflow orchestration.

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
