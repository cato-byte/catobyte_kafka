package co.catobyte.kafka.consumer;

import static co.catobyte.kafka.consumer.SinkFixture.PARTITION;
import static co.catobyte.kafka.consumer.SinkFixture.freshConsumer;
import static co.catobyte.kafka.consumer.SinkFixture.record;
import static co.catobyte.kafka.consumer.SinkFixture.start;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

class TransactionalJdbcSinkTest {

    @Test
    void savesTheRecordsAndTheNextOffsetTogether(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var consumer = freshConsumer();
        var sink = db.sink(consumer).build();
        start(sink, consumer);

        consumer.addRecord(record(0, "p1:10"));
        consumer.addRecord(record(1, "p2:20"));
        consumer.addRecord(record(2, "p3:30"));
        sink.pollOnce();

        assertThat(db.paymentIds()).containsExactly("p1", "p2", "p3");
        assertThat(db.savedOffset()).isEqualTo(3L);
    }

    @Test
    void afterARestartResumesFromTheDatabaseEvenIfKafkaForgotThePosition(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var first = freshConsumer();
        var sink = db.sink(first).commitToKafka(false).build();
        start(sink, first);
        first.addRecord(record(0, "p1:10"));
        first.addRecord(record(1, "p2:20"));
        sink.pollOnce();

        // Restart: a new consumer that would read the topic from the beginning.
        var second = freshConsumer();
        var restarted = db.sink(second).build();
        start(restarted, second);
        second.addRecord(record(0, "p1:10"));
        second.addRecord(record(1, "p2:20"));
        second.addRecord(record(2, "p3:30"));
        restarted.pollOnce();

        assertThat(db.paymentIds()).containsExactly("p1", "p2", "p3");
        assertThat(db.savedOffset()).isEqualTo(3L);
    }

    @Test
    void aCrashInTheMiddleOfABatchLeavesNothingHalfWritten(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var consumer = freshConsumer();
        BatchWriter<String, SinkFixture.Payment> crashAfterWriting = (records, connection) -> {
            SinkFixture.INSERT_PAYMENTS.write(records, connection);
            throw new Error("simulated crash: the process dies here");
        };
        var sink = db.sink(consumer).writer(crashAfterWriting).build();
        start(sink, consumer);
        consumer.addRecord(record(0, "p1:10"));
        consumer.addRecord(record(1, "p2:20"));

        assertThatThrownBy(sink::pollOnce).isInstanceOf(Error.class);
        assertThat(db.paymentIds()).isEmpty();
        assertThat(db.savedOffset()).isNull();

        var afterRestart = freshConsumer();
        var restarted = db.sink(afterRestart).build();
        start(restarted, afterRestart);
        afterRestart.addRecord(record(0, "p1:10"));
        afterRestart.addRecord(record(1, "p2:20"));
        restarted.pollOnce();

        assertThat(db.paymentIds()).containsExactly("p1", "p2");
    }

    @Test
    void sendsPoisonRecordsToTheDeadLetterTopicAndSavesTheRest(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var consumer = freshConsumer();
        var sink = db.sink(consumer).deadLetters(db.deadLetters, ".dlq").build();
        start(sink, consumer);
        consumer.addRecord(record(0, "p1:10"));
        consumer.addRecord(record(1, "not a payment"));
        consumer.addRecord(record(2, "p3:-5"));
        consumer.addRecord(record(3, "p4:40"));
        sink.pollOnce();

        assertThat(db.paymentIds()).containsExactly("p1", "p4");
        assertThat(db.savedOffset()).isEqualTo(4L);
        assertThat(db.deadLetters.history()).hasSize(2).allSatisfy(dead -> {
            assertThat(dead.topic()).isEqualTo("payments.dlq");
            assertThat(DeadLetters.originalTopic(dead.headers())).isEqualTo("payments");
        });
        assertThat(db.deadLetters.history()).extracting(ProducerRecord::value)
                .map(String::new).containsExactly("not a payment", "p3:-5");
    }

    @Test
    void withoutADeadLetterTopicAPoisonRecordStopsTheSinkAndSavesNothing(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var consumer = freshConsumer();
        var sink = db.sink(consumer).build();
        start(sink, consumer);
        consumer.addRecord(record(0, "p1:10"));
        consumer.addRecord(record(1, "not a payment"));

        assertThatThrownBy(sink::pollOnce).isInstanceOf(IllegalStateException.class);
        assertThat(db.paymentIds()).isEmpty();
    }

    @Test
    void whenTheDatabaseIsDownRetriesTheSameBatchInsteadOfDeadLetteringIt(TestInfo test) throws Exception {
        var db = new SinkFixture(test.getDisplayName());
        var flaky = new FailingFirstConnections(db.dataSource, 2);
        var consumer = freshConsumer();
        var sink = db.sink(consumer).dataSource(flaky).deadLetters(db.deadLetters, ".dlq").build();
        sink.subscribe();
        consumer.rebalance(java.util.List.of(PARTITION));
        // MockConsumer forgets a record once returned; a real Kafka log replays it after the rewind.
        Runnable kafkaLog = () -> {
            consumer.addRecord(record(0, "p1:10"));
            consumer.addRecord(record(1, "p2:20"));
        };

        kafkaLog.run();
        sink.pollOnce();
        assertThat(db.paymentIds()).as("database down").isEmpty();
        assertThat(consumer.position(PARTITION)).as("rewound to the start of the batch").isZero();

        kafkaLog.run();
        sink.pollOnce();
        assertThat(db.paymentIds()).as("still down").isEmpty();

        kafkaLog.run();
        sink.pollOnce();

        assertThat(db.paymentIds()).containsExactly("p1", "p2");
        assertThat(db.deadLetters.history()).isEmpty();
    }

    @Test
    void classifiesConnectionErrorsAsTransient() {
        assertThat(TransactionalJdbcSink.isTransient(new SQLTransientConnectionException("down"))).isTrue();
        assertThat(TransactionalJdbcSink.isTransient(new SQLException("lost", "08006"))).isTrue();
        assertThat(TransactionalJdbcSink.isTransient(new SQLException("check constraint", "23513"))).isFalse();
    }

    /**
     * A data source whose first connections fail as if the database were unreachable. Connection
     * {@code 0} is used by the resume step at start-up, so it always works.
     */
    private static final class FailingFirstConnections implements DataSource {
        private final DataSource real;
        private final AtomicInteger failuresLeft;
        private final AtomicInteger calls = new AtomicInteger();

        FailingFirstConnections(DataSource real, int failures) {
            this.real = real;
            this.failuresLeft = new AtomicInteger(failures);
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (calls.getAndIncrement() > 0 && failuresLeft.getAndDecrement() > 0) {
                throw new SQLTransientConnectionException("database unreachable");
            }
            return real.getConnection();
        }

        @Override public Connection getConnection(String u, String p) throws SQLException { return getConnection(); }
        @Override public PrintWriter getLogWriter() { return null; }
        @Override public void setLogWriter(PrintWriter out) { }
        @Override public void setLoginTimeout(int seconds) { }
        @Override public int getLoginTimeout() { return 0; }
        @Override public Logger getParentLogger() { return null; }
        @Override public <T> T unwrap(Class<T> iface) { return null; }
        @Override public boolean isWrapperFor(Class<?> iface) { return false; }
    }
}
