package dev.barinov.warehouse.common;

import java.time.Instant;
import java.time.format.DateTimeParseException;

public final class MeasurementCodec {

    private MeasurementCodec() {
    }

    public static String encode(Measurement m) {
        return m.warehouseId() + '|'
                + m.sensorId() + '|'
                + m.type().name() + '|'
                + m.value() + '|'
                + m.timestamp().toString();
    }

    public static Measurement decode(String payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload is null");
        }
        String[] parts = payload.split("\\|", -1);
        if (parts.length != 5) {
            throw new IllegalArgumentException("expected 5 fields, got " + parts.length);
        }
        try {
            return new Measurement(
                    parts[0],
                    parts[1],
                    SensorType.valueOf(parts[2]),
                    Double.parseDouble(parts[3]),
                    Instant.parse(parts[4])
            );
        } catch (IllegalArgumentException | DateTimeParseException e) {
            throw new IllegalArgumentException("malformed measurement payload: " + payload, e);
        }
    }
}
