package co.catobyte.kafka.autoconfigure;

import co.catobyte.kafka.consumer.TransactionalJdbcSink;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.SmartLifecycle;

/** Starts every {@link SinkDefinition} on its own virtual thread when the application starts. */
public final class SinkRunner implements SmartLifecycle {

    private final List<SinkDefinition<?, ?>> definitions;
    private final DataSource dataSource;
    private final KafkaProperties kafka;
    private final CatobyteKafkaProperties.Sink settings;
    private final List<TransactionalJdbcSink<?, ?>> running = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private KafkaProducer<byte[], byte[]> deadLetters;

    SinkRunner(List<SinkDefinition<?, ?>> definitions, DataSource dataSource, KafkaProperties kafka,
               CatobyteKafkaProperties.Sink settings) {
        this.definitions = definitions;
        this.dataSource = dataSource;
        this.kafka = kafka;
        this.settings = settings;
    }

    @Override
    public synchronized void start() {
        if (definitions.isEmpty()) {
            return;
        }
        deadLetters = new KafkaProducer<>(producerProperties());
        for (SinkDefinition<?, ?> definition : definitions) {
            TransactionalJdbcSink<?, ?> sink = build(definition);
            running.add(sink);
            threads.add(Thread.ofVirtual().name("sink-" + definition.name()).start(sink));
        }
    }

    private <K, V> TransactionalJdbcSink<K, V> build(SinkDefinition<K, V> definition) {
        Properties props = new Properties();
        props.putAll(kafka.buildConsumerProperties());
        props.putAll(TransactionalJdbcSink.consumerProperties(String.join(",", kafka.getBootstrapServers()), definition.name()));
        return TransactionalJdbcSink.<K, V>builder(definition.name())
                .consumer(new KafkaConsumer<>(props))
                .topics(definition.topics())
                .dataSource(dataSource)
                .deserializers(definition.keyDeserializer(), definition.valueDeserializer())
                .writer(definition.writer())
                .offsetsTable(settings.offsetsTable())
                .deadLetters(deadLetters, settings.deadLetterSuffix())
                .pollTimeout(settings.pollTimeout())
                .build();
    }

    private Map<String, Object> producerProperties() {
        Map<String, Object> props = new HashMap<>(kafka.buildProducerProperties());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return props;
    }

    @Override
    public synchronized void stop() {
        running.forEach(TransactionalJdbcSink::stop);
        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        running.clear();
        threads.clear();
        if (deadLetters != null) {
            deadLetters.close();
        }
    }

    @Override
    public synchronized boolean isRunning() {
        return !running.isEmpty();
    }
}
