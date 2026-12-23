package co.catobyte.kafka.streams;

import java.util.List;
import java.util.Properties;
import java.util.function.Consumer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;

/** Runs a topology in memory, with no Kafka broker. Input is "orders.raw", keyed by customer. */
final class TestTopology implements AutoCloseable {

    static final JsonSerde<Order> ORDER_SERDE = JsonSerde.of(Order.class);

    final TopologyTestDriver driver;
    final TestInputTopic<String, Order> input;

    private TestTopology(TopologyTestDriver driver) {
        this.driver = driver;
        this.input = driver.createInputTopic("orders.raw", Serdes.String().serializer(), ORDER_SERDE.serializer());
    }

    static TestTopology build(Consumer<KitStream<String, Order>> steps) {
        return build(steps, new Properties());
    }

    static TestTopology build(Consumer<KitStream<String, Order>> steps, Properties extra) {
        StreamsBuilder builder = new StreamsBuilder();
        steps.accept(KitStream.from(builder, "orders.raw", Serdes.String(), ORDER_SERDE,
                EventTime.of(Order.class, Order::createdAt)));
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, System.getProperty("java.io.tmpdir") + "/kit-streams-" + System.nanoTime());
        props.putAll(extra);
        return new TestTopology(new TopologyTestDriver(builder.build(), props));
    }

    void send(Order order) {
        input.pipeInput(order.customer(), order);
    }

    List<Order> read(String topic) {
        TestOutputTopic<String, Order> out = driver.createOutputTopic(topic, Serdes.String().deserializer(), ORDER_SERDE.deserializer());
        return out.readRecordsToList().stream().map(TestRecord::value).toList();
    }

    List<TestRecord<String, Silence>> readSilences(String topic) {
        return driver.createOutputTopic(topic, Serdes.String().deserializer(), JsonSerde.of(Silence.class).deserializer())
                .readRecordsToList();
    }

    @Override
    public void close() {
        driver.close();
    }
}
