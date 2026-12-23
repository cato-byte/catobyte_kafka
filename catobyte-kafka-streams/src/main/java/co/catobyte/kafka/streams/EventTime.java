package co.catobyte.kafka.streams;

import java.time.Instant;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Uses the time written inside the event (when it happened) instead of the time Kafka received it.
 *
 * <p>Windows, reordering and inactivity detection all depend on this time. When the value has no
 * event time, the record timestamp is used instead.
 */
public final class EventTime<V> implements TimestampExtractor {

    private final Class<V> type;
    private final Function<V, Instant> eventTimeOf;

    private EventTime(Class<V> type, Function<V, Instant> eventTimeOf) {
        this.type = type;
        this.eventTimeOf = eventTimeOf;
    }

    public static <V> EventTime<V> of(Class<V> type, Function<V, Instant> eventTimeOf) {
        return new EventTime<>(type, eventTimeOf);
    }

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (type.isInstance(record.value())) {
            Instant eventTime = eventTimeOf.apply(type.cast(record.value()));
            if (eventTime != null) {
                return eventTime.toEpochMilli();
            }
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
