package dev.barinov.warehouse.common;

import java.time.Instant;
import java.util.Objects;

public record Measurement(
        String warehouseId,
        String sensorId,
        SensorType type,
        double value,
        Instant timestamp
) {
    public Measurement {
        Objects.requireNonNull(warehouseId, "warehouseId");
        Objects.requireNonNull(sensorId, "sensorId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(timestamp, "timestamp");
        if (sensorId.isBlank()) {
            throw new IllegalArgumentException("sensorId is blank");
        }
    }
}
