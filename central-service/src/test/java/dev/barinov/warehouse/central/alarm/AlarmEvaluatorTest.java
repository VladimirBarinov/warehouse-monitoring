package dev.barinov.warehouse.central.alarm;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import dev.barinov.warehouse.central.config.CentralProperties;
import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.SensorType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AlarmEvaluatorTest {

    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Logger logger;
    private AlarmEvaluator evaluator;

    @BeforeEach
    void setUp() {
        evaluator = new AlarmEvaluator(props(Map.of(
                SensorType.TEMPERATURE, 35.0,
                SensorType.HUMIDITY, 50.0
        )));
        logger = (Logger) LoggerFactory.getLogger(AlarmEvaluator.class);
        appender.list.clear();
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(appender);
    }

    @Test
    void shouldFireAlarmWhenTemperatureAboveThreshold() {
        evaluator.evaluate(measurement(SensorType.TEMPERATURE, 40.0));

        assertThat(appender.list)
                .anyMatch(e -> e.getLevel() == Level.WARN
                        && e.getFormattedMessage().startsWith("ALARM"));
    }

    @Test
    void shouldFireAlarmWhenHumidityAboveThreshold() {
        evaluator.evaluate(measurement(SensorType.HUMIDITY, 51.0));

        assertThat(appender.list)
                .anyMatch(e -> e.getLevel() == Level.WARN
                        && e.getFormattedMessage().startsWith("ALARM"));
    }

    @Test
    void atThresholdIsOk() {
        evaluator.evaluate(measurement(SensorType.TEMPERATURE, 35.0));

        assertThat(appender.list)
                .noneMatch(e -> e.getFormattedMessage().startsWith("ALARM"));
    }

    @Test
    void belowThresholdIsOk() {
        evaluator.evaluate(measurement(SensorType.HUMIDITY, 30.0));

        assertThat(appender.list)
                .noneMatch(e -> e.getFormattedMessage().startsWith("ALARM"));
    }

    @Test
    void warnsIfTypeNotConfigured() {
        var partial = new AlarmEvaluator(props(Map.of(SensorType.TEMPERATURE, 35.0)));

        partial.evaluate(measurement(SensorType.HUMIDITY, 99.0));

        assertThat(appender.list)
                .anyMatch(e -> e.getFormattedMessage().contains("no threshold"));
    }

    private static CentralProperties props(Map<SensorType, Double> thresholds) {
        return new CentralProperties(
                new CentralProperties.Kafka("localhost:9092", "measurements", "g", null),
                thresholds
        );
    }

    private static Measurement measurement(SensorType type, double value) {
        return new Measurement("warehouse-1",
                type == SensorType.TEMPERATURE ? "t1" : "h1",
                type, value, Instant.parse("2026-04-29T16:42:11Z"));
    }
}
