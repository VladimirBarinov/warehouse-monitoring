package dev.barinov.warehouse.common;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MeasurementParserTest {

    private final MeasurementParser parser = new MeasurementParser();

    @Test
    void parsesCanonicalForm() {
        assertThat(parser.parse("sensor_id=t1; value=30"))
                .contains(new RawMeasurement("t1", 30.0));
    }

    @Test
    void parses_without_space_after_semicolon() {
        assertThat(parser.parse("sensor_id=t1;value=30"))
                .contains(new RawMeasurement("t1", 30.0));
    }

    @Test
    void decimal_value() {
        assertThat(parser.parse("sensor_id=h1; value=42.7"))
                .contains(new RawMeasurement("h1", 42.7));
    }

    @Test
    void negative_value() {
        assertThat(parser.parse("sensor_id=t1; value=-5.5"))
                .contains(new RawMeasurement("t1", -5.5));
    }

    @Test
    void whitespaceTolerated() {
        assertThat(parser.parse("  sensor_id = t1  ;  value = 30  "))
                .contains(new RawMeasurement("t1", 30.0));
    }

    @Test
    void reversedOrderIsOk() {
        assertThat(parser.parse("value=30; sensor_id=t1"))
                .contains(new RawMeasurement("t1", 30.0));
    }

    @Test
    void rejects_null() {
        assertThat(parser.parse(null)).isEmpty();
    }

    @Test
    void rejects_blank() {
        assertThat(parser.parse("")).isEmpty();
        assertThat(parser.parse("   ")).isEmpty();
    }

    @Test
    void rejects_missing_value() {
        assertThat(parser.parse("sensor_id=t1")).isEmpty();
    }

    @Test
    void rejects_missing_sensor_id() {
        assertThat(parser.parse("value=30")).isEmpty();
    }

    @Test
    void rejects_non_numeric_value() {
        assertThat(parser.parse("sensor_id=t1; value=hot")).isEmpty();
    }

    @Test
    void rejects_empty_sensor_id() {
        assertThat(parser.parse("sensor_id=; value=30")).isEmpty();
    }

    @Test
    void trailingSemicolonOk() {
        assertThat(parser.parse("sensor_id=t1; value=30;"))
                .contains(new RawMeasurement("t1", 30.0));
    }
}
