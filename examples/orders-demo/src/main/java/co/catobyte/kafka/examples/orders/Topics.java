package co.catobyte.kafka.examples.orders;

final class Topics {

    static final String RAW = "orders.raw";
    static final String CLEAN = "orders.clean";
    static final String LATE = "orders.late";
    static final String SILENT_CUSTOMERS = "customers.silent";
    static final String DEAD_LETTERS = "orders.raw.dlq";

    private Topics() {
    }
}
