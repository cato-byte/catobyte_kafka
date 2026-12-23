package co.catobyte.kafka.streams;

import java.time.Duration;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;

/**
 * A Kafka Streams {@link KStream} with the kit's operators added, so a topology reads as a list of
 * steps:
 *
 * <pre>{@code
 * KitStream.from(builder, "orders.raw", Serdes.String(), orderSerde, EventTime.of(Order.class, Order::createdAt))
 *     .deduplicate("orders-dedup", Order::id, Duration.ofMinutes(10))
 *     .reorder("orders-reorder", Duration.ofMinutes(2), "orders.late")
 *     .detectInactivity("customer-silence", Duration.ofHours(24), "customers.silent")
 *     .to("orders.clean");
 * }</pre>
 *
 * <p>Each operator takes a {@code name}: it names the processor and its state stores, and must be
 * unique in the topology and stable across releases, because the state is stored under it.
 */
public final class KitStream<K, V> {

    private final KStream<K, V> stream;
    private final Serde<K> keySerde;
    private final Serde<V> valueSerde;

    private KitStream(KStream<K, V> stream, Serde<K> keySerde, Serde<V> valueSerde) {
        this.stream = stream;
        this.keySerde = keySerde;
        this.valueSerde = valueSerde;
    }

    /** Reads a topic, using the time Kafka received each event. */
    public static <K, V> KitStream<K, V> from(StreamsBuilder builder, String topic, Serde<K> keySerde, Serde<V> valueSerde) {
        return new KitStream<>(builder.stream(topic, Consumed.with(keySerde, valueSerde)), keySerde, valueSerde);
    }

    /** Reads a topic, using the time written inside each event. */
    public static <K, V> KitStream<K, V> from(StreamsBuilder builder, String topic, Serde<K> keySerde, Serde<V> valueSerde,
                                              EventTime<V> eventTime) {
        Consumed<K, V> consumed = Consumed.with(keySerde, valueSerde).withTimestampExtractor(eventTime);
        return new KitStream<>(builder.stream(topic, consumed), keySerde, valueSerde);
    }

    /** Wraps an existing stream, for example after a {@code mapValues} that changed the value type. */
    public static <K, V> KitStream<K, V> of(KStream<K, V> stream, Serde<K> keySerde, Serde<V> valueSerde) {
        return new KitStream<>(stream, keySerde, valueSerde);
    }

    /** Drops events whose id was already seen less than {@code window} ago. */
    public KitStream<K, V> deduplicate(String name, Function<V, String> idOf, Duration window) {
        return next(stream.processValues(new DeduplicateSupplier<>(name, idOf, window), Named.as(name)));
    }

    /** Puts events back in event-time order, waiting up to {@code grace}; events later than that are dropped. */
    public KitStream<K, V> reorder(String name, Duration grace) {
        KStream<K, V> released = stream.process(new ReorderSupplier<>(name, keySerde, valueSerde, grace), Named.as(name));
        return next(released.processValues(HeaderFilter.without(ReorderSupplier.LATE_HEADER), Named.as(name + "-on-time")));
    }

    /** Like {@link #reorder(String, Duration)}, but events that arrive too late go to {@code lateTopic}. */
    public KitStream<K, V> reorder(String name, Duration grace, String lateTopic) {
        KStream<K, V> released = stream.process(new ReorderSupplier<>(name, keySerde, valueSerde, grace), Named.as(name));
        released.processValues(HeaderFilter.with(ReorderSupplier.LATE_HEADER), Named.as(name + "-late"))
                .to(lateTopic, Produced.with(keySerde, valueSerde));
        return next(released.processValues(HeaderFilter.without(ReorderSupplier.LATE_HEADER), Named.as(name + "-on-time")));
    }

    /** Keeps at most one event per key every {@code interval}. */
    public KitStream<K, V> downsample(String name, Duration interval) {
        return next(stream.processValues(new DownsampleSupplier<>(name, keySerde, interval), Named.as(name)));
    }

    /**
     * Writes a {@link Silence} to {@code silenceTopic} when a key sends nothing for {@code timeout},
     * and again when it comes back. Checks every tenth of the timeout, on event time.
     * The events themselves continue unchanged.
     */
    public KitStream<K, V> detectInactivity(String name, Duration timeout, String silenceTopic) {
        Duration checkEvery = timeout.dividedBy(10).isZero() ? Duration.ofMillis(1) : timeout.dividedBy(10);
        return detectInactivity(name, timeout, checkEvery, TimeBase.EVENT_TIME, silenceTopic);
    }

    /** {@link #detectInactivity(String, Duration, String)} with a chosen check interval and clock. */
    public KitStream<K, V> detectInactivity(String name, Duration timeout, Duration checkEvery, TimeBase timeBase,
                                            String silenceTopic) {
        stream.process(new InactivitySupplier<K, V>(name, keySerde, timeout, checkEvery, timeBase), Named.as(name))
                .to(silenceTopic, Produced.with(keySerde, JsonSerde.of(Silence.class)));
        return this;
    }

    /** Applies any plain Kafka Streams step that keeps the key and value types (filter, peek...). */
    public KitStream<K, V> then(UnaryOperator<KStream<K, V>> step) {
        return next(step.apply(stream));
    }

    public void to(String topic) {
        stream.to(topic, Produced.with(keySerde, valueSerde));
    }

    /** The underlying stream, to continue with the plain Kafka Streams API. */
    public KStream<K, V> stream() {
        return stream;
    }

    private KitStream<K, V> next(KStream<K, V> next) {
        return new KitStream<>(next, keySerde, valueSerde);
    }
}
