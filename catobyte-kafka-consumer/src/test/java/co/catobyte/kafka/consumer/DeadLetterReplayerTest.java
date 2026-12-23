package co.catobyte.kafka.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

class DeadLetterReplayerTest {

    private static final TopicPartition DLQ = new TopicPartition("payments.dlq", 0);

    @Test
    void sendsDeadLettersBackToTheirTopicOnlyOnce() {
        MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
        consumer.updatePartitions("payments.dlq", List.of(new PartitionInfo("payments.dlq", 0, Node.noNode(), null, null)));
        consumer.updateBeginningOffsets(Map.of(DLQ, 0L));
        consumer.updateEndOffsets(Map.of(DLQ, 2L));
        var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var replayer = new DeadLetterReplayer(consumer, producer);

        consumer.schedulePollTask(() -> {
            consumer.addRecord(deadLetter(0, "p2:20"));
            consumer.addRecord(deadLetter(1, "p3:30"));
        });
        int first = replayer.replay("payments.dlq");

        assertThat(first).isEqualTo(2);
        assertThat(producer.history()).extracting(ProducerRecord::topic).containsOnly("payments");
        assertThat(producer.history().getFirst().headers().lastHeader(DeadLetters.ORIGINAL_TOPIC)).isNull();

        int second = replayer.replay("payments.dlq");
        assertThat(second).isZero();
        assertThat(producer.history()).hasSize(2);
    }

    private static ConsumerRecord<byte[], byte[]> deadLetter(long offset, String value) {
        ConsumerRecord<byte[], byte[]> original = SinkFixture.record(offset, value);
        ProducerRecord<byte[], byte[]> dead = DeadLetters.of(original, "payments.dlq", new IllegalArgumentException("bad"));
        ConsumerRecord<byte[], byte[]> stored = new ConsumerRecord<>("payments.dlq", 0, offset, dead.key(), dead.value());
        dead.headers().forEach(h -> stored.headers().add(h));
        return stored;
    }

    @SuppressWarnings("unused")
    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
