package dev.barinov.warehouse.central.config;

import dev.barinov.warehouse.common.SensorType;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@ConfigurationProperties("central")
public record CentralProperties(Kafka kafka, Map<SensorType, Double> thresholds) {

    public record Kafka(String bootstrapServers, String topic, String groupId, String autoOffsetReset) {
        public Kafka {
            if (autoOffsetReset == null || autoOffsetReset.isBlank()) {
                autoOffsetReset = "latest";
            }
        }
    }
}
