package co.catobyte.kafka.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DeduplicateTest {

    @Test
    void dropsTheSameIdSeenAgainWithinTheWindow() {
        try (var t = TestTopology.build(s -> s.deduplicate("dedup", Order::id, Duration.ofMinutes(10)).to("out"))) {
            t.send(Order.at("o-1", "alice", 0));
            t.send(Order.at("o-1", "alice", 60));
            t.send(Order.at("o-2", "alice", 61));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("o-1", "o-2");
        }
    }

    @Test
    void letsTheSameIdThroughOnceTheWindowHasPassed() {
        try (var t = TestTopology.build(s -> s.deduplicate("dedup", Order::id, Duration.ofMinutes(10)).to("out"))) {
            t.send(Order.at("o-1", "alice", 0));
            t.send(Order.at("o-1", "alice", 11 * 60));

            assertThat(t.read("out")).hasSize(2);
        }
    }
}
