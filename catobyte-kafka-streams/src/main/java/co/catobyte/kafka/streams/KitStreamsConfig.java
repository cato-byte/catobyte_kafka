package co.catobyte.kafka.streams;

import java.util.Properties;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler;

/** Settings that most production Kafka Streams applications want. */
public final class KitStreamsConfig {

    private KitStreamsConfig() {
    }

    /**
     * Exactly-once processing: reading, updating state and writing results happen in one Kafka
     * transaction, so a crash never produces duplicates or loses state.
     */
    public static Properties exactlyOnce(Properties props) {
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        return props;
    }

    /**
     * A record that cannot be read or processed (a "poison" message) goes to {@code topic}, with the
     * error in its headers, instead of stopping the whole application. Uses the dead-letter queue
     * built into Kafka Streams since 4.2 (KIP-1034).
     */
    public static Properties deadLetterQueue(Properties props, String topic) {
        props.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, topic);
        props.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class);
        props.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueProcessingExceptionHandler.class);
        return props;
    }
}
