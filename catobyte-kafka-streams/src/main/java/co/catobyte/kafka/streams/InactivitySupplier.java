package co.catobyte.kafka.streams;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

/**
 * Emits a {@link Silence} when a key sends nothing for {@code timeout}, and another one when it
 * comes back.
 *
 * <p>Two stores: the last time each active key was seen, and the keys currently silent. A periodic
 * check moves keys from the first to the second.
 */
final class InactivitySupplier<K, V> implements ProcessorSupplier<K, V, K, Silence> {

    private final String lastSeenStore;
    private final String silentStore;
    private final Serde<K> keySerde;
    private final Duration timeout;
    private final Duration checkEvery;
    private final TimeBase timeBase;

    InactivitySupplier(String name, Serde<K> keySerde, Duration timeout, Duration checkEvery, TimeBase timeBase) {
        this.lastSeenStore = name + "-last-seen";
        this.silentStore = name + "-silent";
        this.keySerde = keySerde;
        this.timeout = timeout;
        this.checkEvery = checkEvery;
        this.timeBase = timeBase;
    }

    @Override
    public Set<StoreBuilder<?>> stores() {
        return Set.of(
                Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(lastSeenStore), keySerde, Serdes.Long()),
                Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(silentStore), keySerde, Serdes.Long()));
    }

    @Override
    public Processor<K, V, K, Silence> get() {
        return new Processor<>() {
            private ProcessorContext<K, Silence> context;
            private KeyValueStore<K, Long> lastSeen;
            private KeyValueStore<K, Long> silent;

            @Override
            public void init(ProcessorContext<K, Silence> context) {
                this.context = context;
                this.lastSeen = context.getStateStore(lastSeenStore);
                this.silent = context.getStateStore(silentStore);
                PunctuationType type = timeBase == TimeBase.WALL_CLOCK
                        ? PunctuationType.WALL_CLOCK_TIME
                        : PunctuationType.STREAM_TIME;
                context.schedule(checkEvery, type, this::findSilentKeys);
            }

            @Override
            public void process(Record<K, V> record) {
                K key = record.key();
                Long silentSince = silent.get(key);
                if (silentSince != null) {
                    silent.delete(key);
                    Silence ended = new Silence(Instant.ofEpochMilli(silentSince), Instant.ofEpochMilli(record.timestamp()));
                    context.forward(new Record<>(key, ended, record.timestamp()));
                }
                Long previous = lastSeen.get(key);
                if (previous == null || record.timestamp() > previous) {
                    lastSeen.put(key, record.timestamp());
                }
            }

            private void findSilentKeys(long now) {
                List<KeyValue<K, Long>> nowSilent = new ArrayList<>();
                try (KeyValueIterator<K, Long> all = lastSeen.all()) {
                    all.forEachRemaining(entry -> {
                        if (now - entry.value >= timeout.toMillis()) {
                            nowSilent.add(entry);
                        }
                    });
                }
                for (KeyValue<K, Long> entry : nowSilent) {
                    lastSeen.delete(entry.key);
                    silent.put(entry.key, entry.value);
                    Silence started = new Silence(Instant.ofEpochMilli(entry.value), null);
                    context.forward(new Record<>(entry.key, started, now));
                }
            }
        };
    }
}
