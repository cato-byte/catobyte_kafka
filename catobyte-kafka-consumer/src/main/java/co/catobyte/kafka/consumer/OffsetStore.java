package co.catobyte.kafka.consumer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;

/**
 * Keeps, in a database table, the next Kafka offset to read for each partition of each sink.
 *
 * <p>This table, not Kafka, is the source of truth for where a sink resumes. Because it is updated
 * in the same transaction as the data, the data and the position can never disagree.
 */
public final class OffsetStore {

    private final String table;

    public OffsetStore(String table) {
        if (!table.matches("[A-Za-z_][A-Za-z0-9_.]*")) {
            throw new IllegalArgumentException("not a valid table name: " + table);
        }
        this.table = table;
    }

    /** The CREATE TABLE statement for this store, to run once (or to copy into a migration). */
    public String createTableSql(Dialect dialect) {
        return """
                CREATE TABLE %s (
                  sink_name    %s NOT NULL,
                  topic        %s NOT NULL,
                  partition_no %s NOT NULL,
                  next_offset  %s NOT NULL,
                  updated_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
                  CONSTRAINT %s_pk PRIMARY KEY (sink_name, topic, partition_no)
                )""".formatted(table, dialect.text, dialect.text, dialect.integer, dialect.bigInteger,
                table.replace('.', '_'));
    }

    /** The saved next offsets of {@code sink} for these partitions; partitions never saved are absent. */
    public Map<TopicPartition, Long> load(Connection connection, String sink, Collection<TopicPartition> partitions)
            throws SQLException {
        Map<TopicPartition, Long> offsets = new HashMap<>();
        String sql = "SELECT next_offset FROM " + table + " WHERE sink_name = ? AND topic = ? AND partition_no = ?";
        try (PreparedStatement select = connection.prepareStatement(sql)) {
            for (TopicPartition partition : partitions) {
                select.setString(1, sink);
                select.setString(2, partition.topic());
                select.setInt(3, partition.partition());
                try (ResultSet row = select.executeQuery()) {
                    if (row.next()) {
                        offsets.put(partition, row.getLong(1));
                    }
                }
            }
        }
        return offsets;
    }

    /** Saves the next offsets; runs inside the caller's transaction. */
    public void save(Connection connection, String sink, Map<TopicPartition, Long> nextOffsets) throws SQLException {
        String update = "UPDATE " + table + " SET next_offset = ?, updated_at = CURRENT_TIMESTAMP"
                + " WHERE sink_name = ? AND topic = ? AND partition_no = ?";
        String insert = "INSERT INTO " + table + " (sink_name, topic, partition_no, next_offset) VALUES (?, ?, ?, ?)";
        try (PreparedStatement up = connection.prepareStatement(update);
             PreparedStatement in = connection.prepareStatement(insert)) {
            for (var entry : nextOffsets.entrySet()) {
                up.setLong(1, entry.getValue());
                up.setString(2, sink);
                up.setString(3, entry.getKey().topic());
                up.setInt(4, entry.getKey().partition());
                if (up.executeUpdate() == 0) {
                    in.setString(1, sink);
                    in.setString(2, entry.getKey().topic());
                    in.setInt(3, entry.getKey().partition());
                    in.setLong(4, entry.getValue());
                    in.executeUpdate();
                }
            }
        }
    }
}
