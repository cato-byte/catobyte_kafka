# catobyte_kafka

**Plug-and-play solutions to the hard parts of Apache Kafka**, as a Java 25 library and a Spring Boot starter.

> 🚧 Work in progress. The first release is being built; see the [issues](../../issues) for the roadmap.

Producing and consuming messages is easy. Running Kafka in production is not: duplicates,
out-of-order events, poison messages, retries, exactly-once delivery into a database, schema
evolution, consumer lag. This kit solves each of these once, behind a small API, so that a new
project only declares *what* it needs.

## What it solves

| Problem | Module | You provide |
|---|---|---|
| Duplicate events | `catobyte-kafka-streams` · `deduplicate()` | a function that returns the event id, and a time window |
| Out-of-order and late events | `catobyte-kafka-streams` · `reorder()` | the event time, and a grace period |
| "Nothing heard from X for N hours" | `catobyte-kafka-streams` · `detectInactivity()` | the key, and the timeout |
| Too many events per key | `catobyte-kafka-streams` · `downsample()` | the key, and the interval |
| Poison messages, retries, dead-letter topic | `catobyte-kafka-consumer` | retries and back-off, in YAML |
| Exactly-once into a database | `catobyte-kafka-consumer` · transactional JDBC sink | how to write one batch |

## Stack

Java 25 · Apache Kafka 4 · Kafka Streams · Spring Boot 4 · JUnit 5

## Used by

[catobyte_maritime_compliance](https://github.com/cato-byte/catobyte_maritime_compliance): real-time ship positions (AIS) into an Oracle data warehouse.
