package co.catobyte.kafka.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.listener.DefaultErrorHandler;

class CatobyteKafkaAutoConfigurationTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class, DataSourceAutoConfiguration.class,
                    CatobyteKafkaAutoConfiguration.class))
            .withPropertyValues("spring.datasource.url=jdbc:h2:mem:starter;MODE=Oracle;DB_CLOSE_DELAY=-1");

    @Test
    void listenersGetRetriesAndADeadLetterTopicByDefault() {
        context.run(app -> {
            assertThat(app).hasSingleBean(DefaultErrorHandler.class);
            assertThat(app).hasSingleBean(DeadLetterReplayService.class);
            assertThat(app).hasSingleBean(SinkRunner.class);
        });
    }

    @Test
    void theErrorHandlerCanBeSwitchedOff() {
        context.withPropertyValues("catobyte.kafka.errors.enabled=false")
                .run(app -> assertThat(app).doesNotHaveBean(DefaultErrorHandler.class));
    }

    @Test
    void createsTheOffsetsTableWhenAsked() {
        context.withPropertyValues("catobyte.kafka.sink.create-offsets-table=true",
                        "catobyte.kafka.sink.offsets-table=my_offsets")
                .run(app -> {
                    try (Connection c = app.getBean(DataSource.class).getConnection();
                         ResultSet tables = c.getMetaData().getTables(null, null, "MY_OFFSETS", null)) {
                        assertThat(tables.next()).isTrue();
                    }
                });
    }

    @Test
    void readsTheSettings() {
        context.withPropertyValues("catobyte.kafka.errors.attempts=5", "catobyte.kafka.sink.dialect=postgresql")
                .run(app -> {
                    CatobyteKafkaProperties properties = app.getBean(CatobyteKafkaProperties.class);
                    assertThat(properties.errors().attempts()).isEqualTo(5);
                    assertThat(properties.sink().dialect()).isEqualTo(co.catobyte.kafka.consumer.Dialect.POSTGRESQL);
                    assertThat(properties.errors().deadLetterSuffix()).isEqualTo(".dlq");
                });
    }
}
