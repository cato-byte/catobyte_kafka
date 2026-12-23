package co.catobyte.kafka.examples.orders;

import co.catobyte.kafka.autoconfigure.SinkDefinition;
import co.catobyte.kafka.consumer.BatchWriter;
import co.catobyte.kafka.consumer.SinkRecord;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.util.List;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Saves clean orders exactly once: the starter runs this sink and keeps its offsets in the database. */
@Configuration
public class OrdersSink {

    @Bean
    SinkDefinition<String, Order> ordersSinkDefinition() {
        return new SinkDefinition<>("orders-sink", List.of(Topics.CLEAN),
                new StringDeserializer(), Order.SERDE.deserializer(), insertOrders());
    }

    static BatchWriter<String, Order> insertOrders() {
        return (records, connection) -> {
            String sql = "INSERT INTO orders (id, customer, amount, created_at) VALUES (?, ?, ?, ?)";
            try (PreparedStatement insert = connection.prepareStatement(sql)) {
                for (SinkRecord<String, Order> record : records) {
                    Order order = record.value();
                    insert.setString(1, order.id());
                    insert.setString(2, order.customer());
                    insert.setBigDecimal(3, order.amount());
                    insert.setTimestamp(4, Timestamp.from(order.createdAt()));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        };
    }
}
