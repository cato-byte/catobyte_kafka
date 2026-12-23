package co.catobyte.kafka.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class ReorderTest {

    @Test
    void releasesEventsInEventTimeOrderOnceTheGracePeriodHasPassed() {
        try (var t = TestTopology.build(s -> s.reorder("reorder", Duration.ofSeconds(5), "late").to("out"))) {
            t.send(Order.at("o-10", "alice", 10));
            t.send(Order.at("o-5", "bob", 5));
            t.send(Order.at("o-8", "carol", 8));
            assertThat(t.read("out")).as("still within the grace period").isEmpty();

            t.send(Order.at("o-30", "alice", 30));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("o-5", "o-8", "o-10");
        }
    }

    @Test
    void sendsEventsThatArriveTooLateToTheLateTopic() {
        try (var t = TestTopology.build(s -> s.reorder("reorder", Duration.ofSeconds(5), "late").to("out"))) {
            t.send(Order.at("o-10", "alice", 10));
            t.send(Order.at("o-30", "alice", 30));
            t.send(Order.at("o-3", "bob", 3));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("o-10");
            assertThat(t.read("late")).extracting(Order::id).containsExactly("o-3");
        }
    }
}
