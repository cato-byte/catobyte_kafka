package co.catobyte.kafka.streams;

import java.time.Duration;
import java.time.Instant;

/**
 * A key that stopped sending events: emitted once when the silence is detected
 * ({@code resumedAt} is null), and once more when the key sends an event again.
 */
public record Silence(Instant lastSeen, Instant resumedAt) {

    public boolean isOngoing() {
        return resumedAt == null;
    }

    /** How long the key was silent, or null while the silence goes on. */
    public Duration duration() {
        return isOngoing() ? null : Duration.between(lastSeen, resumedAt);
    }
}
