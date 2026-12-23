package co.catobyte.kafka.consumer;

import java.time.Instant;

/** One event as the {@link BatchWriter} sees it: already deserialized, with where it came from. */
public record SinkRecord<K, V>(String topic, int partition, long offset, Instant timestamp, K key, V value) {
}
