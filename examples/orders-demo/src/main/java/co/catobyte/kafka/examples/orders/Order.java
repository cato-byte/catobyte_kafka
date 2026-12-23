package co.catobyte.kafka.examples.orders;

import co.catobyte.kafka.streams.JsonSerde;
import java.math.BigDecimal;
import java.time.Instant;

public record Order(String id, String customer, BigDecimal amount, Instant createdAt) {

    public static final JsonSerde<Order> SERDE = JsonSerde.of(Order.class);
}
