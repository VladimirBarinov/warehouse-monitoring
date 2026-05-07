package dev.barinov.warehouse.udp;

import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementParser;
import dev.barinov.warehouse.common.RawMeasurement;
import dev.barinov.warehouse.common.SensorType;
import dev.barinov.warehouse.config.WarehouseProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Sinks.EmitFailureHandler;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Component
public class UdpSensorReceiver {

    private static final Logger log = LoggerFactory.getLogger(UdpSensorReceiver.class);

    private final WarehouseProperties properties;
    private final MeasurementParser parser;
    private final Sinks.Many<Measurement> sink;
    private final Clock clock;
    private final List<Connection> connections = new ArrayList<>();

    public UdpSensorReceiver(WarehouseProperties properties,
                             MeasurementParser parser,
                             Sinks.Many<Measurement> sink,
                             Clock clock) {
        this.properties = properties;
        this.parser = parser;
        this.sink = sink;
        this.clock = clock;
    }

    @PostConstruct
    public void start() {
        properties.sensors().forEach((type, sensor) -> {
            Connection c = UdpServer.create()
                    .host("0.0.0.0")
                    .port(sensor.port())
                    .handle((in, out) -> in.receive()
                            .asString(StandardCharsets.UTF_8)
                            .doOnNext(p -> ingest(type, p))
                            .then())
                    .bindNow(Duration.ofSeconds(5));
            connections.add(c);
            log.info("listening for {} on UDP {}", type, sensor.port());
        });
    }

    @PreDestroy
    public void stop() {
        connections.forEach(c -> c.disposeNow(Duration.ofSeconds(2)));
    }

    void ingest(SensorType type, String payload) {
        Optional<RawMeasurement> raw = parser.parse(payload == null ? "" : payload.trim());
        if (raw.isEmpty()) {
            log.warn("malformed {} datagram: '{}'", type, payload);
            return;
        }
        Measurement m = new Measurement(
                properties.id(),
                raw.get().sensorId(),
                type,
                raw.get().value(),
                clock.instant()
        );
        // два UDP eventloop'а пишут в один Sink одновременно -> tryEmitNext
        // время от времени даёт FAIL_NON_SERIALIZED и сообщение теряется.
        // busyLooping ретраит до выхода из конфликта.
        try {
            sink.emitNext(m, EmitFailureHandler.busyLooping(Duration.ofMillis(100)));
        } catch (Sinks.EmissionException e) {
            log.warn("dropped {} after retries", m, e);
        }
    }
}
