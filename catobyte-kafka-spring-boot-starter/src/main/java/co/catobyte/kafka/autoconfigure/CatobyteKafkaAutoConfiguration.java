package co.catobyte.kafka.autoconfigure;

import co.catobyte.kafka.consumer.OffsetStore;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

/**
 * What the starter adds to a Spring Boot application:
 * <ul>
 *   <li>{@code @KafkaListener} methods retry with exponential back-off, then send the record to
 *       {@code <topic>.dlq}, instead of blocking the partition or losing the record;</li>
 *   <li>every {@link SinkDefinition} bean runs as an exactly-once JDBC sink;</li>
 *   <li>a {@link DeadLetterReplayService} to send dead letters back once the cause is fixed.</li>
 * </ul>
 */
@AutoConfiguration(after = {KafkaAutoConfiguration.class, DataSourceAutoConfiguration.class})
@EnableConfigurationProperties(CatobyteKafkaProperties.class)
public class CatobyteKafkaAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(CommonErrorHandler.class)
    @ConditionalOnProperty(prefix = "catobyte.kafka.errors", name = "enabled", matchIfMissing = true)
    DefaultErrorHandler catobyteKafkaErrorHandler(KafkaProperties kafka, CatobyteKafkaProperties properties) {
        CatobyteKafkaProperties.Errors errors = properties.errors();
        var recoverer = new DeadLetterPublishingRecoverer(deadLetterTemplate(kafka),
                (record, error) -> new TopicPartition(record.topic() + errors.deadLetterSuffix(), -1));
        var backOff = new ExponentialBackOffWithMaxRetries(Math.max(0, errors.attempts() - 1));
        backOff.setInitialInterval(errors.initialInterval().toMillis());
        backOff.setMultiplier(errors.multiplier());
        backOff.setMaxInterval(errors.maxInterval().toMillis());
        return new DefaultErrorHandler(recoverer, backOff);
    }

    /**
     * Dead letters keep the type the listener received: raw bytes and strings as they are, any other
     * object as JSON.
     */
    private static KafkaTemplate<Object, Object> deadLetterTemplate(KafkaProperties kafka) {
        Map<Class<?>, Serializer<?>> byType = new LinkedHashMap<>();
        byType.put(byte[].class, new ByteArraySerializer());
        byType.put(String.class, new StringSerializer());
        byType.put(Object.class, new JacksonJsonSerializer<>());
        Map<String, Object> props = kafka.buildProducerProperties();
        props.remove(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        var factory = new DefaultKafkaProducerFactory<Object, Object>(props,
                new DelegatingByTypeSerializer(byType, true), new DelegatingByTypeSerializer(byType, true));
        return new KafkaTemplate<>(factory);
    }

    @Bean
    @ConditionalOnBean(DataSource.class)
    SinkRunner catobyteKafkaSinkRunner(ObjectProvider<SinkDefinition<?, ?>> definitions, DataSource dataSource,
                                       KafkaProperties kafka, CatobyteKafkaProperties properties) throws SQLException {
        if (properties.sink().createOffsetsTable()) {
            createOffsetsTableIfMissing(dataSource, properties.sink());
        }
        return new SinkRunner(definitions.orderedStream().toList(), dataSource, kafka, properties.sink());
    }

    @Bean
    @ConditionalOnMissingBean
    DeadLetterReplayService catobyteDeadLetterReplayService(KafkaProperties kafka) {
        return new DeadLetterReplayService(kafka);
    }

    private static void createOffsetsTableIfMissing(DataSource dataSource, CatobyteKafkaProperties.Sink sink)
            throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            String table = sink.offsetsTable();
            boolean exists;
            try (var tables = connection.getMetaData().getTables(null, null, table.toUpperCase(), null)) {
                exists = tables.next();
            }
            if (!exists) {
                try (var lower = connection.getMetaData().getTables(null, null, table.toLowerCase(), null)) {
                    exists = lower.next();
                }
            }
            if (!exists) {
                try (Statement create = connection.createStatement()) {
                    create.execute(new OffsetStore(table).createTableSql(sink.dialect()));
                }
            }
        }
    }
}
