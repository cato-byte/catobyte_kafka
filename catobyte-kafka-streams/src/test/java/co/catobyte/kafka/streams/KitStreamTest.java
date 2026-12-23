package co.catobyte.kafka.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;

class KitStreamTest {

    @Test
    void chainsOperatorsIntoOnePipeline() {
        try (var t = TestTopology.build(s -> s
                .deduplicate("dedup", Order::id, Duration.ofMinutes(10))
                .reorder("reorder", Duration.ofSeconds(5))
                .then(stream -> stream.filter((customer, order) -> !customer.equals("spam")))
                .to("out"))) {
            t.send(Order.at("o-2", "alice", 2));
            t.send(Order.at("o-1", "alice", 1));
            t.send(Order.at("o-1", "alice", 1));
            t.send(Order.at("o-x", "spam", 3));
            t.send(Order.at("o-9", "bob", 20));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("o-1", "o-2");
        }
    }

    @Test
    void configuresExactlyOnceAndTheDeadLetterQueue() {
        Properties props = KitStreamsConfig.deadLetterQueue(KitStreamsConfig.exactlyOnce(new Properties()), "orders.dlq");

        assertThat(props)
                .containsEntry(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2)
                .containsEntry(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "orders.dlq");
    }

    @Test
    void sendsAPoisonMessageToTheDeadLetterQueueAndKeepsGoing() {
        Properties props = KitStreamsConfig.deadLetterQueue(new Properties(), "orders.dlq");
        try (var t = TestTopology.build(s -> s.to("out"), props)) {
            var raw = t.driver.createInputTopic("orders.raw", Serdes.String().serializer(), Serdes.String().serializer());
            raw.pipeInput("alice", "this is not JSON");
            t.send(Order.at("o-1", "alice", 1));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("o-1");
            var dlq = t.driver.createOutputTopic("orders.dlq", Serdes.String().deserializer(), Serdes.String().deserializer());
            assertThat(dlq.readValuesToList()).containsExactly("this is not JSON");
        }
    }
}
