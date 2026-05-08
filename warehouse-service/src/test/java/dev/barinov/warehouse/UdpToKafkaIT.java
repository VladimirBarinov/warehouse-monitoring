package dev.barinov.warehouse;

import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementCodec;
import dev.barinov.warehouse.common.SensorType;
import dev.barinov.warehouse.config.WarehouseProperties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest(classes = WarehouseApplication.class)
@EnabledIf("dev.barinov.warehouse.DockerSupport#isAvailable")
class UdpToKafkaIT {

    static final int TEMP_PORT = 33480;
    static final int HUM_PORT = 33481;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.3")
    );

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("warehouse.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("warehouse.sensors.TEMPERATURE.port", () -> TEMP_PORT);
        registry.add("warehouse.sensors.HUMIDITY.port", () -> HUM_PORT);
    }

    @Autowired
    WarehouseProperties properties;

    @Test
    void temperatureDatagramReachesKafka() throws Exception {
        sendDatagram(TEMP_PORT, "sensor_id=t1; value=40");

        var received = new AtomicReference<Measurement>();
        try (var consumer = consumer()) {
            consumer.subscribe(singletonList(properties.kafka().topic()));
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                List<ConsumerRecord<String, String>> records = poll(consumer);
                if (records.isEmpty()) return false;
                received.set(MeasurementCodec.decode(records.get(0).value()));
                return true;
            });
        }

        var m = received.get();
        assertThat(m.warehouseId()).isEqualTo(properties.id());
        assertThat(m.sensorId()).isEqualTo("t1");
        assertThat(m.type()).isEqualTo(SensorType.TEMPERATURE);
        assertThat(m.value()).isEqualTo(40.0);
    }

    @Test
    void humidityDatagramReachesKafka() throws Exception {
        sendDatagram(HUM_PORT, "sensor_id=h1; value=80");

        var received = new AtomicReference<Measurement>();
        try (var consumer = consumer()) {
            consumer.subscribe(singletonList(properties.kafka().topic()));
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                for (var record : poll(consumer)) {
                    var m = MeasurementCodec.decode(record.value());
                    if (m.type() == SensorType.HUMIDITY) {
                        received.set(m);
                        return true;
                    }
                }
                return false;
            });
        }

        assertThat(received.get().sensorId()).isEqualTo("h1");
        assertThat(received.get().value()).isEqualTo(80.0);
    }

    private static void sendDatagram(int port, String payload) throws Exception {
        try (var socket = new DatagramSocket()) {
            byte[] data = payload.getBytes(StandardCharsets.UTF_8);
            socket.send(new DatagramPacket(data, data.length, InetAddress.getByName("127.0.0.1"), port));
        }
    }

    private static KafkaConsumer<String, String> consumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(props);
    }

    private static List<ConsumerRecord<String, String>> poll(KafkaConsumer<String, String> consumer) {
        var out = new ArrayList<ConsumerRecord<String, String>>();
        consumer.poll(Duration.ofMillis(500)).forEach(out::add);
        return out;
    }
}
