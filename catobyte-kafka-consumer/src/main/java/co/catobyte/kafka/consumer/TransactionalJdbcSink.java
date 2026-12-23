package co.catobyte.kafka.consumer;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies Kafka topics into a database <b>exactly once</b>, even if the process crashes.
 *
 * <h2>How</h2>
 * Kafka's exactly-once guarantee stops at Kafka. To extend it to a database, each batch of events
 * and the Kafka offsets that follow it are saved in <b>one database transaction</b> (see
 * {@link OffsetStore}). When the sink starts, or gets new partitions, it resumes from the offsets in
 * the database, not from Kafka. Either both the data and the position are saved, or neither is.
 *
 * <h2>Poison records</h2>
 * A record that cannot be deserialized or written must not block the partition. The sink first
 * writes the whole batch; if that fails, it writes the records one at a time, each behind a
 * savepoint, and sends the ones that fail to the dead-letter topic ({@code <topic>.dlq} by default).
 * Dead letters are sent before the transaction commits, so none is ever lost (in a crash one may be
 * sent twice).
 *
 * <h2>Outages</h2>
 * When the database is unreachable (a transient error), nothing is a poison record: the batch is
 * rolled back, the consumer rewinds, and the sink retries with a growing back-off.
 */
public final class TransactionalJdbcSink<K, V> implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TransactionalJdbcSink.class);

    private final String name;
    private final Consumer<byte[], byte[]> consumer;
    private final Collection<String> topics;
    private final DataSource dataSource;
    private final Deserializer<K> keyDeserializer;
    private final Deserializer<V> valueDeserializer;
    private final BatchWriter<K, V> writer;
    private final OffsetStore offsets;
    private final Producer<byte[], byte[]> deadLetterProducer;
    private final String deadLetterSuffix;
    private final Duration pollTimeout;
    private final Backoff backoff;
    private final boolean commitToKafka;
    private volatile boolean running = true;

    private TransactionalJdbcSink(Builder<K, V> b) {
        this.name = Objects.requireNonNull(b.name, "name");
        this.consumer = Objects.requireNonNull(b.consumer, "consumer");
        this.topics = Objects.requireNonNull(b.topics, "topics");
        this.dataSource = Objects.requireNonNull(b.dataSource, "dataSource");
        this.keyDeserializer = Objects.requireNonNull(b.keyDeserializer, "keyDeserializer");
        this.valueDeserializer = Objects.requireNonNull(b.valueDeserializer, "valueDeserializer");
        this.writer = Objects.requireNonNull(b.writer, "writer");
        this.offsets = new OffsetStore(b.offsetsTable);
        this.deadLetterProducer = b.deadLetterProducer;
        this.deadLetterSuffix = b.deadLetterSuffix;
        this.pollTimeout = b.pollTimeout;
        this.backoff = new Backoff(b.retryMin, b.retryMax);
        this.commitToKafka = b.commitToKafka;
    }

    public static <K, V> Builder<K, V> builder(String name) {
        return new Builder<K, V>().name(name);
    }

    /** Consumer settings the sink needs: raw bytes, no auto-commit, only committed transactions. */
    public static Properties consumerProperties(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }

    /** Subscribes to the topics; partitions resume from the offsets saved in the database. */
    public void subscribe() {
        consumer.subscribe(topics, new ResumeFromDatabase());
    }

    /** Subscribes, then saves batches until {@link #stop()} is called. */
    @Override
    public void run() {
        subscribe();
        try {
            while (running) {
                pollOnce();
            }
        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        } finally {
            consumer.close();
        }
    }

    public void stop() {
        running = false;
        consumer.wakeup();
    }

    @Override
    public void close() {
        stop();
    }

    /** Reads one batch and saves it. Returns the number of records read. */
    public int pollOnce() {
        ConsumerRecords<byte[], byte[]> batch = consumer.poll(pollTimeout);
        if (batch.isEmpty()) {
            return 0;
        }
        try {
            save(batch);
            backoff.reset();
        } catch (TransientFailure e) {
            log.warn("Sink {}: database unavailable, will retry the batch: {}", name, e.getCause().toString());
            rewind(batch);
            backoff.sleep();
        }
        return batch.count();
    }

    private void save(ConsumerRecords<byte[], byte[]> batch) {
        List<Poison> poison = new ArrayList<>();
        List<Decoded<K, V>> decoded = decode(batch, poison);
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                writeIsolatingPoison(connection, decoded, poison);
                sendToDeadLetters(poison);
                offsets.save(connection, name, nextOffsets(batch));
                connection.commit();
            } catch (Throwable t) {
                rollbackQuietly(connection);
                throw t;
            }
        } catch (SQLException e) {
            if (isTransient(e)) {
                throw new TransientFailure(e);
            }
            throw new IllegalStateException("Sink " + name + " cannot save a batch", e);
        }
        if (commitToKafka) {
            // Only so that lag tools show the right position; the database stays the source of truth.
            consumer.commitAsync(nextKafkaOffsets(batch), null);
        }
    }

    private List<Decoded<K, V>> decode(ConsumerRecords<byte[], byte[]> batch, List<Poison> poison) {
        List<Decoded<K, V>> decoded = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> raw : batch) {
            try {
                K key = keyDeserializer.deserialize(raw.topic(), raw.headers(), raw.key());
                V value = valueDeserializer.deserialize(raw.topic(), raw.headers(), raw.value());
                SinkRecord<K, V> record = new SinkRecord<>(raw.topic(), raw.partition(), raw.offset(),
                        Instant.ofEpochMilli(raw.timestamp()), key, value);
                decoded.add(new Decoded<>(raw, record));
            } catch (RuntimeException e) {
                poison.add(new Poison(raw, e));
            }
        }
        return decoded;
    }

    /** Writes the whole batch; if that fails, writes record by record and sets the failing ones aside. */
    private void writeIsolatingPoison(Connection connection, List<Decoded<K, V>> decoded, List<Poison> poison)
            throws SQLException {
        if (decoded.isEmpty()) {
            return;
        }
        Savepoint beforeBatch = connection.setSavepoint();
        try {
            writer.write(decoded.stream().map(Decoded::record).toList(), connection);
            return;
        } catch (SQLException | RuntimeException e) {
            failIfTransient(e);
            connection.rollback(beforeBatch);
        }
        for (Decoded<K, V> one : decoded) {
            Savepoint beforeRecord = connection.setSavepoint();
            try {
                writer.write(List.of(one.record()), connection);
            } catch (SQLException | RuntimeException e) {
                failIfTransient(e);
                connection.rollback(beforeRecord);
                poison.add(new Poison(one.raw(), e));
            }
        }
    }

    private void sendToDeadLetters(List<Poison> poison) {
        if (poison.isEmpty()) {
            return;
        }
        if (deadLetterProducer == null) {
            throw new IllegalStateException("Sink " + name + " met a record it cannot save and has no dead-letter topic: "
                    + poison.getFirst().error());
        }
        for (Poison p : poison) {
            String topic = p.raw().topic() + deadLetterSuffix;
            log.warn("Sink {}: {}-{}@{} sent to {}: {}", name, p.raw().topic(), p.raw().partition(), p.raw().offset(),
                    topic, p.error().toString());
            try {
                deadLetterProducer.send(DeadLetters.of(p.raw(), topic, p.error())).get();
            } catch (ExecutionException e) {
                throw new TransientFailure(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TransientFailure(e);
            }
        }
    }

    private void rewind(ConsumerRecords<byte[], byte[]> batch) {
        for (TopicPartition partition : batch.partitions()) {
            consumer.seek(partition, batch.records(partition).getFirst().offset());
        }
    }

    private static Map<TopicPartition, Long> nextOffsets(ConsumerRecords<byte[], byte[]> batch) {
        Map<TopicPartition, Long> next = new HashMap<>();
        for (TopicPartition partition : batch.partitions()) {
            next.put(partition, batch.records(partition).getLast().offset() + 1);
        }
        return next;
    }

    private static Map<TopicPartition, OffsetAndMetadata> nextKafkaOffsets(ConsumerRecords<byte[], byte[]> batch) {
        Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
        nextOffsets(batch).forEach((partition, offset) -> next.put(partition, new OffsetAndMetadata(offset)));
        return next;
    }

    /** True for errors that say "try again later" (connection lost, timeout) rather than "this data is bad". */
    static boolean isTransient(Throwable e) {
        if (e instanceof SQLTransientException || e instanceof SQLRecoverableException
                || e instanceof SQLNonTransientConnectionException) {
            return true;
        }
        return e instanceof SQLException sql && sql.getSQLState() != null && sql.getSQLState().startsWith("08");
    }

    private static void failIfTransient(Exception e) {
        if (isTransient(e)) {
            throw new TransientFailure(e);
        }
    }

    private static void rollbackQuietly(Connection connection) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            log.warn("Rollback failed", e);
        }
    }

    /** On (re)assignment, moves each partition to the offset saved in the database. */
    private final class ResumeFromDatabase implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            try (Connection connection = dataSource.getConnection()) {
                Map<TopicPartition, Long> saved = offsets.load(connection, name, partitions);
                saved.forEach(consumer::seek);
                log.info("Sink {}: resuming {} from the database", name, saved);
            } catch (SQLException e) {
                throw new IllegalStateException("Sink " + name + " cannot read its saved offsets", e);
            }
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            // Nothing to do: every batch is already committed in the database.
        }
    }

    private record Decoded<K, V>(ConsumerRecord<byte[], byte[]> raw, SinkRecord<K, V> record) {
    }

    private record Poison(ConsumerRecord<byte[], byte[]> raw, Exception error) {
    }

    private static final class TransientFailure extends RuntimeException {
        TransientFailure(Throwable cause) {
            super(cause);
        }
    }

    /** Settings of a sink; {@code name}, consumer, topics, data source, deserializers and writer are required. */
    public static final class Builder<K, V> {
        private String name;
        private Consumer<byte[], byte[]> consumer;
        private Collection<String> topics;
        private DataSource dataSource;
        private Deserializer<K> keyDeserializer;
        private Deserializer<V> valueDeserializer;
        private BatchWriter<K, V> writer;
        private String offsetsTable = "kafka_sink_offsets";
        private Producer<byte[], byte[]> deadLetterProducer;
        private String deadLetterSuffix = ".dlq";
        private Duration pollTimeout = Duration.ofSeconds(1);
        private Duration retryMin = Duration.ofSeconds(1);
        private Duration retryMax = Duration.ofMinutes(1);
        private boolean commitToKafka = true;

        /** Identifies the sink in the offsets table; keep it stable. */
        public Builder<K, V> name(String name) { this.name = name; return this; }

        /** A consumer created with {@link #consumerProperties}. */
        public Builder<K, V> consumer(Consumer<byte[], byte[]> consumer) { this.consumer = consumer; return this; }

        public Builder<K, V> topics(Collection<String> topics) { this.topics = List.copyOf(topics); return this; }

        public Builder<K, V> dataSource(DataSource dataSource) { this.dataSource = dataSource; return this; }

        public Builder<K, V> deserializers(Deserializer<K> key, Deserializer<V> value) {
            this.keyDeserializer = key;
            this.valueDeserializer = value;
            return this;
        }

        public Builder<K, V> writer(BatchWriter<K, V> writer) { this.writer = writer; return this; }

        public Builder<K, V> offsetsTable(String table) { this.offsetsTable = table; return this; }

        /** Where poison records go: {@code <topic><suffix>}. Without it, a poison record stops the sink. */
        public Builder<K, V> deadLetters(Producer<byte[], byte[]> producer, String suffix) {
            this.deadLetterProducer = producer;
            this.deadLetterSuffix = suffix;
            return this;
        }

        public Builder<K, V> pollTimeout(Duration timeout) { this.pollTimeout = timeout; return this; }

        /** Back-off between retries while the database is unavailable. */
        public Builder<K, V> retryBackoff(Duration min, Duration max) {
            this.retryMin = min;
            this.retryMax = max;
            return this;
        }

        /** Also commit offsets to Kafka after each batch, for lag monitoring. Default true. */
        public Builder<K, V> commitToKafka(boolean commit) { this.commitToKafka = commit; return this; }

        public TransactionalJdbcSink<K, V> build() {
            return new TransactionalJdbcSink<>(this);
        }
    }
}
