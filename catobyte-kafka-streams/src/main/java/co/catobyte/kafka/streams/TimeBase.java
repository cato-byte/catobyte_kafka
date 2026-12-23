package co.catobyte.kafka.streams;

/**
 * The clock used to decide that a key has been silent for too long.
 *
 * <ul>
 *   <li>{@link #EVENT_TIME}: the latest event time seen by the application. Correct when replaying
 *       old data, but it stops if the whole input stops.</li>
 *   <li>{@link #WALL_CLOCK}: the machine clock. Detects a total outage, but is wrong on replays.</li>
 * </ul>
 */
public enum TimeBase {
    EVENT_TIME,
    WALL_CLOCK
}
