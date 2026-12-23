package co.catobyte.kafka.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DownsampleTest {

    @Test
    void keepsAtMostOneEventPerKeyPerInterval() {
        try (var t = TestTopology.build(s -> s.downsample("sample", Duration.ofSeconds(30)).to("out"))) {
            t.send(Order.at("a-0", "alice", 0));
            t.send(Order.at("a-10", "alice", 10));
            t.send(Order.at("b-10", "bob", 10));
            t.send(Order.at("a-30", "alice", 30));
            t.send(Order.at("a-61", "alice", 61));
            t.send(Order.at("a-75", "alice", 75));

            assertThat(t.read("out")).extracting(Order::id).containsExactly("a-0", "b-10", "a-30", "a-61");
        }
    }
}
