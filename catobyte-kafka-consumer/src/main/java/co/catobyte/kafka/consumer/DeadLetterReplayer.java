package co.catobyte.kafka.consumer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * Sends dead letters back to the topic they came from, once the cause is fixed.
 *
 * <p>The replayer remembers how far it got (it commits its position in its own consumer group), so
 * running it twice does not replay the same dead letter twice. Its consumer must use a dedicated
 * group id and byte-array deserializers.
 */
public final class DeadLetterReplayer {

    /** Stop after this many empty reads in a row, even if the end offset was not reached (e.g. records deleted by retention). */
    private static final int MAX_EMPTY_POLLS = 5;
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);

    private final Consumer<byte[], byte[]> consumer;
    private final Producer<byte[], byte[]> producer;

    public DeadLetterReplayer(Consumer<byte[], byte[]> consumer, Producer<byte[], byte[]> producer) {
        this.consumer = consumer;
        this.producer = producer;
    }

    /** Replays every dead letter not replayed yet. Returns how many were sent back. */
    public int replay(String deadLetterTopic) {
        return replay(deadLetterTopic, record -> true);
    }

    /**
     * Replays the dead letters not replayed yet that match {@code which} (for example those of one
     * exception class); the others are skipped for good.
     */
    public int replay(String deadLetterTopic, Predicate<ConsumerRecord<byte[], byte[]>> which) {
        List<TopicPartition> partitions = consumer.partitionsFor(deadLetterTopic).stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .toList();
        consumer.assign(partitions);
        startWhereTheLastReplayStopped(partitions);
        Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

        int replayed = 0;
        int emptyPolls = 0;
        while (!reached(end) && emptyPolls < MAX_EMPTY_POLLS) {
            var records = consumer.poll(POLL_TIMEOUT);
            emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
            for (ConsumerRecord<byte[], byte[]> record : records) {
                if (record.offset() >= end.get(new TopicPartition(record.topic(), record.partition()))) {
                    continue;
                }
                String original = DeadLetters.originalTopic(record.headers());
                if (original != null && which.test(record)) {
                    producer.send(new ProducerRecord<>(original, null, record.key(), record.value(),
                            DeadLetters.withoutDeadLetterHeaders(record.headers())));
                    replayed++;
                }
            }
        }
        producer.flush();
        Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();
        end.forEach((partition, offset) -> done.put(partition, new OffsetAndMetadata(offset)));
        consumer.commitSync(done);
        return replayed;
    }

    private void startWhereTheLastReplayStopped(List<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(new java.util.HashSet<>(partitions));
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata last = committed.get(partition);
            if (last == null) {
                consumer.seekToBeginning(List.of(partition));
            } else {
                consumer.seek(partition, last.offset());
            }
        }
    }

    private boolean reached(Map<TopicPartition, Long> end) {
        return end.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }
}
