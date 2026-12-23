# catobyte_kafka

**Plug-and-play solutions to the hard parts of Apache Kafka**, as a Java 25 library and a Spring Boot starter.

Producing and consuming messages is easy. Running Kafka in production is not: sources send the
same event twice, events arrive out of order, a key goes silent and nobody notices, one malformed
message blocks a partition, and "exactly once" stops at Kafka's border, so a crash duplicates rows
in the database. This kit solves each of these once, behind a small API, so a new project only
declares *what* it needs.

```java
KitStream.from(builder, "orders.raw", Serdes.String(), orderSerde, EventTime.of(Order.class, Order::createdAt))
    .deduplicate("orders-dedup", Order::id, Duration.ofMinutes(10))
    .reorder("orders-reorder", Duration.ofSeconds(5), "orders.late")
    .detectInactivity("customer-silence", Duration.ofHours(24), "customers.silent")
    .to("orders.clean");
```

```java
@Bean
SinkDefinition<String, Order> ordersSink() {   // saved exactly once, even if the process crashes
    return new SinkDefinition<>("orders-sink", List.of("orders.clean"),
            new StringDeserializer(), orderSerde.deserializer(), new OrderWriter());
}
```

## What it solves

| Problem | Where | You provide |
|---|---|---|
| The same event delivered twice | `KitStream.deduplicate` | a function that returns the event id, and a time window |
| Events out of order | `KitStream.reorder` | the event time, and a grace period; later events go to a topic of their own |
| Far more events than needed | `KitStream.downsample` | an interval: at most one event per key per interval |
| "Nothing heard from X for N hours" | `KitStream.detectInactivity` | a timeout; you get a `Silence` when the key goes quiet and when it comes back |
| A malformed message stops a Streams app | `KitStreamsConfig.deadLetterQueue` | a topic name (uses the dead-letter queue built into Kafka Streams 4.2+) |
| Exactly-once into a database | `TransactionalJdbcSink` / `SinkDefinition` | how to write one batch |
| A poison record blocks the partition | `TransactionalJdbcSink` | nothing: it is isolated and sent to `<topic>.dlq` |
| Database outage | `TransactionalJdbcSink` | nothing: the batch is retried with back-off, never dead-lettered |
| Listener retries and dead letters | Spring Boot starter | `catobyte.kafka.errors.*` settings |
| Replaying dead letters once fixed | `DeadLetterReplayer` / `DeadLetterReplayService` | the dead-letter topic |

## How it works, and why

**Exactly-once into a database.** Kafka's exactly-once guarantee covers reading from and writing to
Kafka, not a database. The sink saves each batch *and the next Kafka offsets* in the same database
transaction, in a small `kafka_sink_offsets` table. On start-up and after every rebalance it moves
each partition to the offset found in the database. A crash before the commit loses nothing (the
batch is read again); a crash after it duplicates nothing (the position moved with the data).
Offsets are also committed to Kafka afterwards, only so that lag tools keep working.

**Poison records.** The sink reads raw bytes and deserializes them itself, so a record it cannot
read is caught like one it cannot write. It writes the whole batch first; if that fails, it
writes record by record, each behind a savepoint, and the failing records go to `<topic>.dlq` with
the error in their headers. Dead letters are sent before the commit, so none is ever lost.

**Outages are not poison.** A connection error (`SQLTransientException`, SQL state `08…`) means
"try later", not "bad data": the batch is rolled back, the consumer rewinds and the sink waits,
doubling the wait up to a maximum. Without this distinction, a database restart would send a whole
batch of good records to the dead-letter topic.

**Two clocks for inactivity.** On event time (the default) a replay of last month's data gives
the same results as the live run, but if the whole input stops, event time stops too. On the wall
clock a total outage is detected, but replays are wrong. The choice is explicit (`TimeBase`).

**State survives restarts.** Every operator keeps its state in a Kafka Streams store backed by a
changelog topic: seen ids, the reorder buffer, last-seen times. Operator names name these stores,
so keep them stable between releases.

## Modules

| Module | Depends on | Use it when |
|---|---|---|
| `catobyte-kafka-streams` | `kafka-streams` | you write Kafka Streams topologies |
| `catobyte-kafka-consumer` | `kafka-clients` | you copy topics into a database, with or without Spring |
| `catobyte-kafka-spring-boot-starter` | both, Spring Boot 4 | you use Spring Boot: add it and declare beans |
| `examples/orders-demo` | the starter | you want to see everything run |

## Use it

Releases are published to GitHub Packages. Add the repository and the dependency:

```xml
<repositories>
  <repository>
    <id>github</id>
    <url>https://maven.pkg.github.com/cato-byte/catobyte_kafka</url>
  </repository>
</repositories>

<dependency>
  <groupId>co.catobyte.kafka</groupId>
  <artifactId>catobyte-kafka-spring-boot-starter</artifactId>
  <version>0.1.0</version>
</dependency>
```

GitHub Packages needs a token even for public packages: in `~/.m2/settings.xml`, add a server with
id `github`, your GitHub user name, and a token with the `read:packages` scope.

Starter settings (all optional):

```yaml
catobyte:
  kafka:
    errors:                    # @KafkaListener methods
      attempts: 3
      initial-interval: 1s
      multiplier: 2.0
      max-interval: 1m
      dead-letter-suffix: .dlq
    sink:                      # SinkDefinition beans
      offsets-table: kafka_sink_offsets
      create-offsets-table: false   # or create it with OffsetStore.createTableSql(Dialect.ORACLE)
      dialect: oracle               # oracle or postgresql
```

## Run the example

Needs Docker and Java 25. Kafka is limited to 768 MB of memory.

```bash
docker compose up -d                                  # one Kafka broker
mvn -q install -DskipTests
java -Xmx384m -jar examples/orders-demo/target/orders-demo-0.1.0.jar
```

The demo sends an order every 200 ms, one in ten twice and one in ten two seconds late; customer
"dave" stops ordering after five minutes. Clean orders are saved in an H2 file database
(`target/orders-demo`). On a run of 75 seconds followed by a restart, 770 orders were saved, 770 of
them distinct, and the restart resumed from the offsets stored in the database.

## Build and test

```bash
mvn verify
```

The tests need no Kafka broker and no Docker: Kafka Streams operators run in `TopologyTestDriver`,
the sink runs against `MockConsumer` and an in-memory H2 database in Oracle mode. They cover a
crash in the middle of a transaction, a restart after Kafka forgot the position, poison records,
a database outage, dead-letter replay, and the Spring Boot auto-configuration.

## Releases

Push a tag `v<version>` matching the version in `pom.xml`, with notes in [CHANGELOG.md](CHANGELOG.md).
The [release workflow](.github/workflows/release.yml) runs every test, publishes the Maven packages
to GitHub Packages, and creates a GitHub release with the jars and their SHA-256 checksums.

## Roadmap

Outbox, crypto-shredding for personal data, fault injection, a web console, Avro and Schema
Registry, metrics: see the [issues](https://github.com/cato-byte/catobyte_kafka/issues).

## Used by

[catobyte_maritime_compliance](https://github.com/cato-byte/catobyte_maritime_compliance): real-time ship positions (AIS) into an Oracle data warehouse.

## Stack

Java 25 · Apache Kafka 4.4 · Kafka Streams · Spring Boot 4.2 · Spring for Apache Kafka 4.2 · JUnit 6 · H2
