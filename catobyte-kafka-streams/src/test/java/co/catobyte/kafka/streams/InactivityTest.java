package co.catobyte.kafka.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;

class InactivityTest {

    private static final Duration ONE_HOUR = Duration.ofHours(1);

    @Test
    void reportsAKeyThatStopsSendingAndAgainWhenItComesBack() {
        try (var t = TestTopology.build(s -> s.detectInactivity("silence", ONE_HOUR, "silent").to("out"))) {
            t.send(Order.at("a-1", "alice", 0));
            t.send(Order.at("b-1", "bob", 0));
            t.send(Order.at("b-2", "bob", 50 * 60));
            t.send(Order.at("b-3", "bob", 100 * 60));

            var started = t.readSilences("silent");
            assertThat(started).extracting(TestRecord::key).containsExactly("alice");
            assertThat(started.getFirst().value().isOngoing()).isTrue();
            assertThat(started.getFirst().value().lastSeen()).isEqualTo(Order.T0);

            t.send(Order.at("a-2", "alice", 120 * 60));

            var ended = t.readSilences("silent");
            assertThat(ended).extracting(TestRecord::key).containsExactly("alice");
            assertThat(ended.getFirst().value().duration()).isEqualTo(Duration.ofHours(2));
        }
    }

    @Test
    void reportsASilenceOnlyOnce() {
        try (var t = TestTopology.build(s -> s.detectInactivity("silence", ONE_HOUR, "silent").to("out"))) {
            t.send(Order.at("a-1", "alice", 0));
            for (int minutes = 70; minutes <= 300; minutes += 10) {
                t.send(Order.at("b-" + minutes, "bob", minutes * 60L));
            }
            assertThat(t.readSilences("silent")).extracting(TestRecord::key).containsExactly("alice");
        }
    }

    @Test
    void canUseTheWallClockToDetectThatTheWholeInputStopped() {
        try (var t = TestTopology.build(s -> s.detectInactivity("silence", ONE_HOUR, Duration.ofMinutes(1),
                TimeBase.WALL_CLOCK, "silent").to("out"), new Properties())) {
            t.input.pipeInput("alice", Order.at("a-1", "alice", 0), java.time.Instant.now());
            t.driver.advanceWallClockTime(Duration.ofHours(1).plusMinutes(1));

            // Event time of the input is T0 (2026-01-01), far older than "now": alice is silent.
            assertThat(t.readSilences("silent")).extracting(TestRecord::key).containsExactly("alice");
        }
    }
}
