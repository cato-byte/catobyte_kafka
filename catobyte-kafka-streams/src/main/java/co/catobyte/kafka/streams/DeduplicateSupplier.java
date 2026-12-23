package co.catobyte.kafka.streams;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.function.Function;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;

/**
 * Drops an event when an event with the same id was already seen less than {@code window} ago.
 *
 * <p>Kafka delivers at least once, and sources often send the same event twice, so duplicates are
 * normal. The ids seen recently are kept in a window store: it is saved to a changelog topic, so
 * deduplication still works after a restart, and old ids expire on their own.
 */
final class DeduplicateSupplier<K, V> implements FixedKeyProcessorSupplier<K, V, V> {

    private final String storeName;
    private final Function<V, String> idOf;
    private final Duration window;

    DeduplicateSupplier(String name, Function<V, String> idOf, Duration window) {
        this.storeName = name + "-seen-ids";
        this.idOf = idOf;
        this.window = window;
    }

    @Override
    public Set<StoreBuilder<?>> stores() {
        Duration retention = window.multipliedBy(2);
        return Set.of(Stores.windowStoreBuilder(
                Stores.persistentWindowStore(storeName, retention, window, false),
                Serdes.String(), Serdes.Long()));
    }

    @Override
    public FixedKeyProcessor<K, V, V> get() {
        return new FixedKeyProcessor<>() {
            private FixedKeyProcessorContext<K, V> context;
            private WindowStore<String, Long> seenIds;

            @Override
            public void init(FixedKeyProcessorContext<K, V> context) {
                this.context = context;
                this.seenIds = context.getStateStore(storeName);
            }

            @Override
            public void process(FixedKeyRecord<K, V> record) {
                if (record.value() == null) {
                    context.forward(record);
                    return;
                }
                String id = idOf.apply(record.value());
                long time = record.timestamp();
                if (seenWithinWindow(id, time)) {
                    return;
                }
                seenIds.put(id, time, time);
                context.forward(record);
            }

            private boolean seenWithinWindow(String id, long time) {
                Instant from = Instant.ofEpochMilli(time).minus(window);
                Instant to = Instant.ofEpochMilli(time).plus(window);
                try (WindowStoreIterator<Long> earlier = seenIds.fetch(id, from, to)) {
                    return earlier.hasNext();
                }
            }
        };
    }
}
