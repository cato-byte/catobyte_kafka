package co.catobyte.kafka.autoconfigure;

import co.catobyte.kafka.consumer.DeadLetterReplayer;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

/** Sends the dead letters of a topic back to where they came from, for example from an admin endpoint. */
public final class DeadLetterReplayService {

    private final KafkaProperties kafka;

    DeadLetterReplayService(KafkaProperties kafka) {
        this.kafka = kafka;
    }

    /** Replays the dead letters of {@code deadLetterTopic} not replayed yet; returns how many. */
    public int replay(String deadLetterTopic) {
        Map<String, Object> consumerProps = new HashMap<>(kafka.buildConsumerProperties());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "catobyte-replayer-" + deadLetterTopic);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        Map<String, Object> producerProps = new HashMap<>(kafka.buildProducerProperties());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (var consumer = new KafkaConsumer<byte[], byte[]>(consumerProps);
             var producer = new KafkaProducer<byte[], byte[]>(producerProps)) {
            return new DeadLetterReplayer(consumer, producer).replay(deadLetterTopic);
        }
    }
}
