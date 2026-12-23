package co.catobyte.kafka.consumer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

/**
 * Builds dead-letter records: the original bytes, untouched, plus headers saying where they came
 * from and why they failed.
 *
 * <p>The header names are the ones Spring for Apache Kafka uses, so dead letters from this kit and
 * from Spring listeners can be read and replayed the same way.
 */
public final class DeadLetters {

    public static final String ORIGINAL_TOPIC = "kafka_dlt-original-topic";
    public static final String ORIGINAL_PARTITION = "kafka_dlt-original-partition";
    public static final String ORIGINAL_OFFSET = "kafka_dlt-original-offset";
    public static final String EXCEPTION_CLASS = "kafka_dlt-exception-fqcn";
    public static final String EXCEPTION_MESSAGE = "kafka_dlt-exception-message";

    private DeadLetters() {
    }

    public static ProducerRecord<byte[], byte[]> of(ConsumerRecord<byte[], byte[]> failed, String deadLetterTopic,
                                                    Exception error) {
        Headers headers = new RecordHeaders(failed.headers().toArray());
        headers.add(ORIGINAL_TOPIC, failed.topic().getBytes(StandardCharsets.UTF_8));
        headers.add(ORIGINAL_PARTITION, ByteBuffer.allocate(Integer.BYTES).putInt(failed.partition()).array());
        headers.add(ORIGINAL_OFFSET, ByteBuffer.allocate(Long.BYTES).putLong(failed.offset()).array());
        headers.add(EXCEPTION_CLASS, error.getClass().getName().getBytes(StandardCharsets.UTF_8));
        headers.add(EXCEPTION_MESSAGE, String.valueOf(error.getMessage()).getBytes(StandardCharsets.UTF_8));
        return new ProducerRecord<>(deadLetterTopic, null, failed.key(), failed.value(), headers);
    }

    /** The topic a dead letter came from, or null if it has no such header. */
    public static String originalTopic(Headers headers) {
        Header header = headers.lastHeader(ORIGINAL_TOPIC);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    /** Headers of a dead letter without the dead-letter headers, to send it back to its topic. */
    static Headers withoutDeadLetterHeaders(Headers headers) {
        Headers clean = new RecordHeaders();
        for (Header header : headers) {
            if (!header.key().startsWith("kafka_dlt-")) {
                clean.add(header);
            }
        }
        return clean;
    }
}
