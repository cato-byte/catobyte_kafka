package co.catobyte.kafka.consumer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.h2.jdbcx.JdbcDataSource;

/**
 * A topic "payments" with one partition, an in-memory database in Oracle mode, and a sink that
 * writes "id:amount" values into a PAYMENTS table whose amount must be positive.
 */
final class SinkFixture {

    static final String TOPIC = "payments";
    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    final DataSource dataSource;
    final MockProducer<byte[], byte[]> deadLetters =
            new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

    SinkFixture(String databaseName) throws SQLException {
        JdbcDataSource h2 = new JdbcDataSource();
        h2.setURL("jdbc:h2:mem:" + databaseName + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        this.dataSource = h2;
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute(new OffsetStore("kafka_sink_offsets").createTableSql(Dialect.ORACLE));
            s.execute("CREATE TABLE payments (id VARCHAR2(20) PRIMARY KEY, amount NUMBER CHECK (amount > 0))");
        }
    }

    /** A fresh consumer, as after a restart: Kafka itself remembers nothing. */
    static MockConsumer<byte[], byte[]> freshConsumer() {
        MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        return consumer;
    }

    static ConsumerRecord<byte[], byte[]> record(long offset, String value) {
        return new ConsumerRecord<>(TOPIC, 0, offset, ("k" + offset).getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8));
    }

    static final BatchWriter<String, Payment> INSERT_PAYMENTS = (records, connection) -> {
        try (PreparedStatement insert = connection.prepareStatement("INSERT INTO payments (id, amount) VALUES (?, ?)")) {
            for (SinkRecord<String, Payment> r : records) {
                insert.setString(1, r.value().id());
                insert.setInt(2, r.value().amount());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    };

    TransactionalJdbcSink.Builder<String, Payment> sink(MockConsumer<byte[], byte[]> consumer) {
        return TransactionalJdbcSink.<String, Payment>builder("payments-sink")
                .consumer(consumer)
                .topics(List.of(TOPIC))
                .dataSource(dataSource)
                .deserializers(new StringDeserializer(), Payment.DESERIALIZER)
                .writer(INSERT_PAYMENTS)
                .retryBackoff(Duration.ofMillis(1), Duration.ofMillis(5));
    }

    /** Subscribes and assigns the partition, which triggers the resume-from-database step. */
    static <K, V> void start(TransactionalJdbcSink<K, V> sink, MockConsumer<byte[], byte[]> consumer) {
        sink.subscribe();
        consumer.rebalance(List.of(PARTITION));
    }

    List<String> paymentIds() throws SQLException {
        return query("SELECT id FROM payments ORDER BY id");
    }

    Long savedOffset() throws SQLException {
        List<String> rows = query("SELECT next_offset FROM kafka_sink_offsets");
        return rows.isEmpty() ? null : Long.parseLong(rows.getFirst());
    }

    private List<String> query(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            List<String> values = new java.util.ArrayList<>();
            while (rs.next()) {
                values.add(rs.getString(1));
            }
            return values;
        }
    }

    record Payment(String id, int amount) {
        static final Deserializer<Payment> DESERIALIZER = (topic, bytes) -> {
            String[] parts = new String(bytes, StandardCharsets.UTF_8).split(":");
            return new Payment(parts[0], Integer.parseInt(parts[1]));
        };
    }
}
