package co.catobyte.kafka.autoconfigure;

import co.catobyte.kafka.consumer.Dialect;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings under {@code catobyte.kafka.*}.
 *
 * <pre>
 * catobyte.kafka.errors.attempts=3
 * catobyte.kafka.errors.initial-interval=1s
 * catobyte.kafka.errors.dead-letter-suffix=.dlq
 * catobyte.kafka.sink.offsets-table=kafka_sink_offsets
 * catobyte.kafka.sink.create-offsets-table=true
 * catobyte.kafka.sink.dialect=oracle
 * </pre>
 */
@ConfigurationProperties("catobyte.kafka")
public record CatobyteKafkaProperties(@DefaultValue Errors errors, @DefaultValue Sink sink) {

    /** Retries and dead-letter topic for {@code @KafkaListener} methods. */
    public record Errors(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("3") int attempts,
            @DefaultValue("1s") Duration initialInterval,
            @DefaultValue("2.0") double multiplier,
            @DefaultValue("1m") Duration maxInterval,
            @DefaultValue(".dlq") String deadLetterSuffix) {
    }

    /** Exactly-once JDBC sinks declared as {@link SinkDefinition} beans. */
    public record Sink(
            @DefaultValue("kafka_sink_offsets") String offsetsTable,
            @DefaultValue("false") boolean createOffsetsTable,
            @DefaultValue("oracle") Dialect dialect,
            @DefaultValue(".dlq") String deadLetterSuffix,
            @DefaultValue("1s") Duration pollTimeout) {
    }
}
