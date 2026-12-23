package co.catobyte.kafka.examples.orders;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

class OrdersTopologyTest {

    private static final Instant T0 = Instant.parse("2026-12-24T10:00:00Z");

    @Test
    void cleanOrdersAreUniqueAndInOrder() {
        StreamsBuilder builder = new StreamsBuilder();
        OrdersTopology.define(builder);
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, System.getProperty("java.io.tmpdir") + "/orders-test-" + System.nanoTime());

        try (var driver = new TopologyTestDriver(builder.build(), props)) {
            var raw = driver.createInputTopic(Topics.RAW, Serdes.String().serializer(), Order.SERDE.serializer());
            raw.pipeInput("alice", order("o-2", 2));
            raw.pipeInput("alice", order("o-1", 1));
            raw.pipeInput("alice", order("o-1", 1));
            raw.pipeInput("bob", order("o-9", 60));

            var clean = driver.createOutputTopic(Topics.CLEAN, Serdes.String().deserializer(), Order.SERDE.deserializer());
            assertThat(clean.readValuesToList()).extracting(Order::id).containsExactly("o-1", "o-2");
        }
    }

    private static Order order(String id, long seconds) {
        return new Order(id, "alice", BigDecimal.TEN, T0.plusSeconds(seconds));
    }
}
