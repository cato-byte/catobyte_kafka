package co.catobyte.kafka.consumer;

/** The database the offsets table lives in; only the table definition differs. */
public enum Dialect {
    ORACLE("VARCHAR2(249)", "NUMBER(10)", "NUMBER(19)"),
    POSTGRESQL("VARCHAR(249)", "INTEGER", "BIGINT");

    final String text;
    final String integer;
    final String bigInteger;

    Dialect(String text, String integer, String bigInteger) {
        this.text = text;
        this.integer = integer;
        this.bigInteger = bigInteger;
    }
}
