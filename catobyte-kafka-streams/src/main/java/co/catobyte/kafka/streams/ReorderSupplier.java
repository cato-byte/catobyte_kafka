package co.catobyte.kafka.streams;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

/**
 * Puts events back in event-time order.
 *
 * <p>Events are held in a buffer for {@code grace}. When the application's event time has moved
 * {@code grace} past an event, that event is released, oldest first. An event older than the last
 * one released can no longer be put in order: it is forwarded at once, marked with the
 * {@link #LATE_HEADER} header, and {@link KitStream#reorder} sends it to a separate topic or drops it.
 *
 * <p>The buffer is a sorted, persistent store keyed by {@code time-topic-partition-offset}, so it
 * survives a restart. Headers of buffered events are not kept.
 */
final class ReorderSupplier<K, V> implements ProcessorSupplier<K, V, K, V> {

    static final String LATE_HEADER = "catobyte.late";

    private static final String WATERMARK_KEY = "~released-up-to";

    private final String storeName;
    private final Serde<K> keySerde;
    private final Serde<V> valueSerde;
    private final Duration grace;

    ReorderSupplier(String name, Serde<K> keySerde, Serde<V> valueSerde, Duration grace) {
        this.storeName = name + "-buffer";
        this.keySerde = keySerde;
        this.valueSerde = valueSerde;
        this.grace = grace;
    }

    @Override
    public Set<StoreBuilder<?>> stores() {
        return Set.of(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(storeName), Serdes.String(), Serdes.ByteArray()));
    }

    @Override
    public Processor<K, V, K, V> get() {
        return new Processor<>() {
            private ProcessorContext<K, V> context;
            private KeyValueStore<String, byte[]> buffer;
            private long releasedUpTo = Long.MIN_VALUE;

            @Override
            public void init(ProcessorContext<K, V> context) {
                this.context = context;
                this.buffer = context.getStateStore(storeName);
                byte[] saved = buffer.get(WATERMARK_KEY);
                if (saved != null) {
                    releasedUpTo = ByteBuffer.wrap(saved).getLong();
                }
                Duration checkEvery = grace.dividedBy(4).isZero() ? Duration.ofMillis(1) : grace.dividedBy(4);
                context.schedule(checkEvery, PunctuationType.STREAM_TIME, this::release);
            }

            @Override
            public void process(Record<K, V> record) {
                if (record.timestamp() < releasedUpTo) {
                    RecordHeaders headers = new RecordHeaders(record.headers().toArray());
                    headers.add(LATE_HEADER, "true".getBytes(StandardCharsets.UTF_8));
                    context.forward(record.withHeaders(headers));
                    return;
                }
                buffer.put(bufferKey(record), encode(record));
            }

            /** Releases, oldest first, every buffered event older than (event time - grace). */
            private void release(long streamTime) {
                long releaseBefore = streamTime - grace.toMillis();
                List<KeyValue<String, byte[]>> ready = new ArrayList<>();
                try (KeyValueIterator<String, byte[]> it = buffer.range(timePrefix(0), timePrefix(releaseBefore) + "~")) {
                    it.forEachRemaining(ready::add);
                }
                for (KeyValue<String, byte[]> entry : ready) {
                    long time = Long.parseLong(entry.key.substring(0, 20));
                    buffer.delete(entry.key);
                    context.forward(decode(entry.value, time));
                    releasedUpTo = Math.max(releasedUpTo, time);
                }
                if (!ready.isEmpty()) {
                    buffer.put(WATERMARK_KEY, ByteBuffer.allocate(Long.BYTES).putLong(releasedUpTo).array());
                }
            }

            private String bufferKey(Record<K, V> record) {
                String origin = context.recordMetadata()
                        .map(m -> m.topic() + "-" + m.partition() + "-" + m.offset())
                        .orElse("x-" + System.nanoTime());
                return timePrefix(record.timestamp()) + "-" + origin;
            }

            private byte[] encode(Record<K, V> record) {
                String topic = context.recordMetadata().map(RecordMetadata::topic).orElse("");
                byte[] key = keySerde.serializer().serialize(topic, record.key());
                byte[] value = valueSerde.serializer().serialize(topic, record.value());
                key = key == null ? new byte[0] : key;
                value = value == null ? new byte[0] : value;
                return ByteBuffer.allocate(Integer.BYTES + key.length + value.length)
                        .putInt(key.length).put(key).put(value).array();
            }

            private Record<K, V> decode(byte[] bytes, long time) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                byte[] key = new byte[buf.getInt()];
                buf.get(key);
                byte[] value = new byte[buf.remaining()];
                buf.get(value);
                K k = keySerde.deserializer().deserialize("", key);
                V v = valueSerde.deserializer().deserialize("", value);
                return new Record<>(k, v, time);
            }
        };
    }

    /** Zero-padded, so that the sorted store orders entries by time. */
    private static String timePrefix(long time) {
        return String.format("%020d", Math.max(0, time));
    }
}
