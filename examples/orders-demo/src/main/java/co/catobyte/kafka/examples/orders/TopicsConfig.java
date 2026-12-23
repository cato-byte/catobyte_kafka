package co.catobyte.kafka.examples.orders;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Creates the topics at start-up, so Kafka Streams never starts on a missing topic. */
@Configuration
class TopicsConfig {

    @Bean
    NewTopic rawOrders() { return TopicBuilder.name(Topics.RAW).partitions(3).build(); }

    @Bean
    NewTopic cleanOrders() { return TopicBuilder.name(Topics.CLEAN).partitions(3).build(); }

    @Bean
    NewTopic lateOrders() { return TopicBuilder.name(Topics.LATE).partitions(3).build(); }

    @Bean
    NewTopic silentCustomers() { return TopicBuilder.name(Topics.SILENT_CUSTOMERS).partitions(3).build(); }

    @Bean
    NewTopic deadLetters() { return TopicBuilder.name(Topics.DEAD_LETTERS).partitions(3).build(); }
}
