package dev.barinov.warehouse.central;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import dev.barinov.warehouse.central.alarm.AlarmEvaluator;
import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementCodec;
import dev.barinov.warehouse.common.SensorType;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest(
        classes = CentralApplication.class,
        properties = {"central.kafka.auto-offset-reset=earliest"}
)
@EnabledIf("dev.barinov.warehouse.central.DockerSupport#isAvailable")
class KafkaToAlarmIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.3")
    );

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("central.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Logger evaluatorLogger;

    @BeforeEach
    void attachLogger() {
        evaluatorLogger = (Logger) LoggerFactory.getLogger(AlarmEvaluator.class);
        appender.list.clear();
        appender.start();
        evaluatorLogger.addAppender(appender);
    }

    @AfterEach
    void detachLogger() {
        evaluatorLogger.detachAppender(appender);
    }

    @Test
    void firesAlarmOnHighTemperature() throws Exception {
        publish(new Measurement("warehouse-1", "t1", SensorType.TEMPERATURE, 40.0, Instant.now()));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(appender.list)
                        .anyMatch(e -> e.getLevel() == Level.WARN
                                && e.getFormattedMessage().startsWith("ALARM"))
        );
    }

    @Test
    void noAlarmWhenWithinThreshold() throws Exception {
        publish(new Measurement("warehouse-1", "h1", SensorType.HUMIDITY, 30.0, Instant.now()));

        Thread.sleep(3_000);
        assertThat(appender.list)
                .noneMatch(e -> e.getFormattedMessage().startsWith("ALARM"));
    }

    private static void publish(Measurement m) throws Exception {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(
                    "measurements", m.sensorId(), MeasurementCodec.encode(m)
            )).get();
        }
    }
}
