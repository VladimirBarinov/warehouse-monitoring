package dev.barinov.warehouse.common;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public final class MeasurementParser {

    public Optional<RawMeasurement> parse(String input) {
        if (input == null) {
            return Optional.empty();
        }
        var fields = new HashMap<String, String>();
        for (String part : input.split(";")) {
            String segment = part.trim();
            if (segment.isEmpty()) {
                continue;
            }
            int eq = segment.indexOf('=');
            if (eq <= 0 || eq == segment.length() - 1) {
                return Optional.empty();
            }
            fields.put(segment.substring(0, eq).trim(), segment.substring(eq + 1).trim());
        }
        String sensorId = fields.get("sensor_id");
        String valueRaw = fields.get("value");
        if (sensorId == null || sensorId.isBlank() || valueRaw == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(new RawMeasurement(sensorId, Double.parseDouble(valueRaw)));
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }
}
