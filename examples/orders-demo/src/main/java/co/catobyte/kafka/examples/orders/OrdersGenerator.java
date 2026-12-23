package co.catobyte.kafka.examples.orders;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Sends a synthetic order every 200 ms. One in ten is sent twice, one in ten is two seconds older
 * than the others, and one customer stops ordering after a while: the problems the pipeline solves.
 */
@Component
class OrdersGenerator {

    private static final List<String> CUSTOMERS = List.of("alice", "bob", "carol", "dave");

    private final KafkaTemplate<String, byte[]> kafka;
    private final Random random = new Random();
    private final Instant start = Instant.now();

    OrdersGenerator(KafkaTemplate<String, byte[]> kafka) {
        this.kafka = kafka;
    }

    @Scheduled(fixedRate = 200)
    void sendOrder() {
        Instant now = Instant.now();
        String customer = pickCustomer(now);
        Instant createdAt = random.nextInt(10) == 0 ? now.minusSeconds(2) : now;
        Order order = new Order(UUID.randomUUID().toString(), customer,
                BigDecimal.valueOf(random.nextInt(10_000), 2), createdAt);
        byte[] json = Order.SERDE.serializer().serialize(Topics.RAW, order);
        kafka.send(Topics.RAW, customer, json);
        if (random.nextInt(10) == 0) {
            kafka.send(Topics.RAW, customer, json);
        }
    }

    /** "dave" stops ordering five minutes after start, so the inactivity detector fires. */
    private String pickCustomer(Instant now) {
        boolean daveGone = now.isAfter(start.plusSeconds(300));
        List<String> active = daveGone ? CUSTOMERS.subList(0, 3) : CUSTOMERS;
        return active.get(random.nextInt(active.size()));
    }
}
