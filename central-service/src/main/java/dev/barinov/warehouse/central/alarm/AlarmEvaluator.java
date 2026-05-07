package dev.barinov.warehouse.central.alarm;

import dev.barinov.warehouse.central.config.CentralProperties;
import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.SensorType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class AlarmEvaluator {

    private static final Logger log = LoggerFactory.getLogger(AlarmEvaluator.class);

    private final Map<SensorType, Double> thresholds;

    public AlarmEvaluator(CentralProperties properties) {
        this.thresholds = properties.thresholds();
    }

    public void evaluate(Measurement m) {
        Double t = thresholds.get(m.type());
        if (t == null) {
            log.warn("no threshold for {} (sensor={})", m.type(), m.sensorId());
            return;
        }
        if (m.value() >= t) {
            log.warn("ALARM warehouse={} sensor={} type={} value={} threshold={} at={}",
                    m.warehouseId(), m.sensorId(), m.type(), m.value(), t, m.timestamp());
        } else {
            log.info("OK warehouse={} sensor={} type={} value={} threshold={}",
                    m.warehouseId(), m.sensorId(), m.type(), m.value(), t);
        }
    }
}
