package co.catobyte.kafka.consumer;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * Writes one batch of events to the database, on the connection it is given.
 *
 * <p>Do not commit or roll back: the sink owns the transaction, so that the events and the Kafka
 * offsets are saved together.
 */
@FunctionalInterface
public interface BatchWriter<K, V> {

    void write(List<SinkRecord<K, V>> records, Connection connection) throws SQLException;
}
