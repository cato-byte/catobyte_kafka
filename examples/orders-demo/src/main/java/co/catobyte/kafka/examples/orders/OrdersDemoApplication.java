package co.catobyte.kafka.examples.orders;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Generates synthetic orders (with duplicates and out of order, like a real source), cleans them
 * with Kafka Streams, and saves them exactly once in a database.
 *
 * <p>Run Kafka with {@code docker compose up -d} at the repository root, then this application.
 */
@SpringBootApplication
@EnableKafkaStreams
@EnableScheduling
public class OrdersDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrdersDemoApplication.class, args);
    }
}
