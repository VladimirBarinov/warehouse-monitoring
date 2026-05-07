package dev.barinov.warehouse.common;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class MeasurementParser {

    private static final Pattern PATTERN = Pattern.compile(
            "sensor_id\\s*=\\s*(?<id>[A-Za-z0-9_-]+)\\s*;\\s*value\\s*=\\s*(?<v>-?\\d+(?:\\.\\d+)?)"
    );

    public Optional<RawMeasurement> parse(String input) {
        if (input == null) {
            return Optional.empty();
        }
        Matcher m = PATTERN.matcher(input.trim());
        if (!m.find()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new RawMeasurement(m.group("id"), Double.parseDouble(m.group("v"))));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }
}
