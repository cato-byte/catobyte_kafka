package co.catobyte.kafka.streams;

import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

/** Keeps the records that have (or do not have) a given header. */
final class HeaderFilter<K, V> implements FixedKeyProcessorSupplier<K, V, V> {

    private final String header;
    private final boolean keepIfPresent;

    private HeaderFilter(String header, boolean keepIfPresent) {
        this.header = header;
        this.keepIfPresent = keepIfPresent;
    }

    static <K, V> HeaderFilter<K, V> with(String header) {
        return new HeaderFilter<>(header, true);
    }

    static <K, V> HeaderFilter<K, V> without(String header) {
        return new HeaderFilter<>(header, false);
    }

    @Override
    public FixedKeyProcessor<K, V, V> get() {
        return new FixedKeyProcessor<>() {
            private FixedKeyProcessorContext<K, V> context;

            @Override
            public void init(FixedKeyProcessorContext<K, V> context) {
                this.context = context;
            }

            @Override
            public void process(FixedKeyRecord<K, V> record) {
                boolean present = record.headers().lastHeader(header) != null;
                if (present == keepIfPresent) {
                    context.forward(record);
                }
            }
        };
    }
}
