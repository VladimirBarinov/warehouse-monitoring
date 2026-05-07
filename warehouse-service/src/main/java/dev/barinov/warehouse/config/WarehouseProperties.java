package dev.barinov.warehouse.config;

import dev.barinov.warehouse.common.SensorType;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@ConfigurationProperties("warehouse")
public record WarehouseProperties(String id, Map<SensorType, Sensor> sensors) {

    public record Sensor(int port) {
    }
}
