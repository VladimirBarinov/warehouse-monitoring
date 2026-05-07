package dev.barinov.warehouse.udp;

import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementParser;
import dev.barinov.warehouse.common.SensorType;
import dev.barinov.warehouse.config.WarehouseProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class UdpSensorReceiverTest {

    private static final Instant FIXED = Instant.parse("2026-04-29T16:42:11Z");

    private Sinks.Many<Measurement> sink;
    private UdpSensorReceiver receiver;

    @BeforeEach
    void setUp() {
        var props = new WarehouseProperties(
                "warehouse-1",
                new WarehouseProperties.Kafka("localhost:9092", "measurements"),
                Map.of(
                        SensorType.TEMPERATURE, new WarehouseProperties.Sensor(33480),
                        SensorType.HUMIDITY, new WarehouseProperties.Sensor(33481)
                )
        );
        sink = Sinks.many().multicast().onBackpressureBuffer();
        receiver = new UdpSensorReceiver(
                props, new MeasurementParser(), sink,
                Clock.fixed(FIXED, ZoneOffset.UTC)
        );
    }

    @Test
    void emitsParsedMeasurement() {
        Flux<Measurement> stream = sink.asFlux();

        receiver.ingest(SensorType.TEMPERATURE, "sensor_id=t1; value=36.5");

        StepVerifier.create(stream.next())
                .assertNext(m -> {
                    assertThat(m.warehouseId()).isEqualTo("warehouse-1");
                    assertThat(m.sensorId()).isEqualTo("t1");
                    assertThat(m.type()).isEqualTo(SensorType.TEMPERATURE);
                    assertThat(m.value()).isEqualTo(36.5);
                    assertThat(m.timestamp()).isEqualTo(FIXED);
                })
                .verifyComplete();
    }

    @Test
    void dropsGarbage() {
        Flux<Measurement> stream = sink.asFlux();

        receiver.ingest(SensorType.HUMIDITY, "лажа какая-то");
        sink.tryEmitComplete();

        StepVerifier.create(stream)
                .expectNextCount(0)
                .verifyComplete();
    }

    @Test
    void typeIsTakenFromBoundPort() {
        Flux<Measurement> stream = sink.asFlux();

        receiver.ingest(SensorType.HUMIDITY, "sensor_id=h1; value=42");

        StepVerifier.create(stream.next())
                .assertNext(m -> assertThat(m.type()).isEqualTo(SensorType.HUMIDITY))
                .verifyComplete();
    }
}
