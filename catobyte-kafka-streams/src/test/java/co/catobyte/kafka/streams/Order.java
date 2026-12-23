package co.catobyte.kafka.streams;

import java.time.Instant;

/** A small event used by the tests. */
record Order(String id, String customer, Instant createdAt) {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static Order at(String id, String customer, long secondsAfterT0) {
        return new Order(id, customer, T0.plusSeconds(secondsAfterT0));
    }
}
