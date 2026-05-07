package dev.barinov.warehouse;

import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementParser;
import dev.barinov.warehouse.config.WarehouseProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import reactor.core.publisher.Sinks;

import java.time.Clock;

@SpringBootApplication
@EnableConfigurationProperties(WarehouseProperties.class)
public class WarehouseApplication {

    public static void main(String[] args) {
        SpringApplication.run(WarehouseApplication.class, args);
    }

    @Bean
    MeasurementParser measurementParser() {
        return new MeasurementParser();
    }

    @Bean
    Sinks.Many<Measurement> measurementSink() {
        return Sinks.many().multicast().onBackpressureBuffer();
    }

    @Bean
    Clock systemClock() {
        return Clock.systemUTC();
    }
}
