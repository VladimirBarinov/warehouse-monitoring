package dev.barinov.warehouse.udp;

import dev.barinov.warehouse.common.SensorType;
import dev.barinov.warehouse.config.WarehouseProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Component
public class UdpSensorReceiver {

    private static final Logger log = LoggerFactory.getLogger(UdpSensorReceiver.class);

    private final WarehouseProperties properties;
    private final List<Connection> connections = new ArrayList<>();

    public UdpSensorReceiver(WarehouseProperties properties) {
        this.properties = properties;
    }

    @PostConstruct
    public void start() {
        properties.sensors().forEach((type, sensor) -> {
            Connection c = UdpServer.create()
                    .host("localhost")
                    .port(sensor.port())
                    .handle((in, out) -> in.receive()
                            .asString(StandardCharsets.UTF_8)
                            .doOnNext(p -> log.info("got {} datagram: {}", type, p))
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
}
