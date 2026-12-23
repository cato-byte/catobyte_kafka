package co.catobyte.kafka.examples.orders;

import co.catobyte.kafka.streams.EventTime;
import co.catobyte.kafka.streams.KitStream;
import java.time.Duration;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** The whole cleaning pipeline: each line is one problem solved by the kit. */
@Configuration
public class OrdersTopology {

    @Bean
    KitStream<String, Order> orders(StreamsBuilder builder) {
        return define(builder);
    }

    static KitStream<String, Order> define(StreamsBuilder builder) {
        KitStream<String, Order> clean = KitStream
                .from(builder, Topics.RAW, Serdes.String(), Order.SERDE, EventTime.of(Order.class, Order::createdAt))
                .deduplicate("orders-dedup", Order::id, Duration.ofMinutes(10))
                .reorder("orders-reorder", Duration.ofSeconds(5), Topics.LATE)
                .detectInactivity("customer-silence", Duration.ofMinutes(2), Topics.SILENT_CUSTOMERS);
        clean.to(Topics.CLEAN);
        return clean;
    }
}
