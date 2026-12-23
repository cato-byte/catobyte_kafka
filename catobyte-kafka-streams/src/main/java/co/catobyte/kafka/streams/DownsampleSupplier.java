package co.catobyte.kafka.streams;

import java.time.Duration;
import java.util.Set;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

/**
 * Keeps at most one event per key every {@code interval}, by event time.
 *
 * <p>Useful when a source sends far more events than the business needs, for example a ship
 * reporting its position every few seconds when one position a minute is enough.
 */
final class DownsampleSupplier<K, V> implements FixedKeyProcessorSupplier<K, V, V> {

    private final String storeName;
    private final Serde<K> keySerde;
    private final long intervalMs;

    DownsampleSupplier(String name, Serde<K> keySerde, Duration interval) {
        this.storeName = name + "-last-kept";
        this.keySerde = keySerde;
        this.intervalMs = interval.toMillis();
    }

    @Override
    public Set<StoreBuilder<?>> stores() {
        return Set.of(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(storeName), keySerde, Serdes.Long()));
    }

    @Override
    public FixedKeyProcessor<K, V, V> get() {
        return new FixedKeyProcessor<>() {
            private FixedKeyProcessorContext<K, V> context;
            private KeyValueStore<K, Long> lastKept;

            @Override
            public void init(FixedKeyProcessorContext<K, V> context) {
                this.context = context;
                this.lastKept = context.getStateStore(storeName);
            }

            @Override
            public void process(FixedKeyRecord<K, V> record) {
                Long previous = lastKept.get(record.key());
                if (previous == null || record.timestamp() - previous >= intervalMs) {
                    lastKept.put(record.key(), record.timestamp());
                    context.forward(record);
                }
            }
        };
    }
}
