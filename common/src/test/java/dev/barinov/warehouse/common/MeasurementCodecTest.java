package dev.barinov.warehouse.common;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MeasurementCodecTest {

    @Test
    void roundTrip() {
        var original = new Measurement(
                "wh-1", "t1", SensorType.TEMPERATURE, 36.4,
                Instant.parse("2026-04-29T16:42:11Z")
        );

        String encoded = MeasurementCodec.encode(original);
        Measurement decoded = MeasurementCodec.decode(encoded);

        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void rejectsTooFewFields() {
        assertThatThrownBy(() -> MeasurementCodec.decode("only|two|fields"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsUnknownType() {
        assertThatThrownBy(() -> MeasurementCodec.decode("wh|s|UNKNOWN|1.0|2026-04-29T16:42:11Z"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsBadTimestamp() {
        assertThatThrownBy(() -> MeasurementCodec.decode("wh|s|TEMPERATURE|1.0|not-a-date"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
