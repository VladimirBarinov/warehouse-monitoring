package dev.barinov.warehouse.config;

import dev.barinov.warehouse.common.SensorType;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@ConfigurationProperties("warehouse")
public record WarehouseProperties(String id, Kafka kafka, Map<SensorType, Sensor> sensors) {

    public record Kafka(String bootstrapServers, String topic) {
    }

    public record Sensor(int port) {
    }
}
