package co.catobyte.kafka.autoconfigure;

import co.catobyte.kafka.consumer.BatchWriter;
import java.util.List;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Declares an exactly-once sink: declare one as a bean and the starter runs it.
 *
 * <pre>{@code
 * @Bean
 * SinkDefinition<String, Order> ordersSink() {
 *     return new SinkDefinition<>("orders-sink", List.of("orders.clean"),
 *             new StringDeserializer(), new JsonDeserializer<>(Order.class), new OrderWriter());
 * }
 * }</pre>
 *
 * @param name used as the consumer group id and as the key in the offsets table; keep it stable
 */
public record SinkDefinition<K, V>(String name, List<String> topics, Deserializer<K> keyDeserializer,
                                   Deserializer<V> valueDeserializer, BatchWriter<K, V> writer) {
}
