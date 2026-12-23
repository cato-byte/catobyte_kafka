# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). A release is published by pushing a
`v<version>` tag; see [Releases](README.md#releases).

## [Unreleased]

## [0.1.0] - 2026-12-23

### Added

- `catobyte-kafka-streams`: `KitStream`, a Kafka Streams stream with four reusable operators:
  `deduplicate` (window of recently seen ids), `reorder` (event-time buffer with a grace period,
  late events to their own topic), `downsample` (at most one event per key per interval) and
  `detectInactivity` (a `Silence` event when a key goes quiet and when it comes back, on event
  time or wall-clock time). `EventTime` reads the time from the event; `KitStreamsConfig` turns on
  exactly-once processing and the dead-letter queue built into Kafka Streams 4.2+.
- `catobyte-kafka-consumer`: `TransactionalJdbcSink`, exactly-once delivery from Kafka into a
  database by saving the data and the next offsets in one transaction; poison records isolated
  with savepoints and sent to `<topic>.dlq`; database outages retried with back-off instead of
  dead-lettered. `DeadLetterReplayer` sends dead letters back to their topic, once.
- `catobyte-kafka-spring-boot-starter`: retries and dead-letter topics for `@KafkaListener`
  methods, `SinkDefinition` beans run as exactly-once sinks on virtual threads, offsets table
  created on demand, `DeadLetterReplayService`.
- `examples/orders-demo`: synthetic orders with duplicates, disorder and a customer who stops
  ordering, cleaned with Kafka Streams and saved exactly once; `docker-compose.yml` runs one Kafka
  broker sized for a laptop.

[Unreleased]: https://github.com/cato-byte/catobyte_kafka/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/cato-byte/catobyte_kafka/releases/tag/v0.1.0
