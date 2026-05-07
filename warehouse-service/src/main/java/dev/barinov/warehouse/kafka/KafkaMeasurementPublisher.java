package dev.barinov.warehouse.kafka;

import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.config.WarehouseProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;

import java.util.HashMap;
import java.util.Map;

@Component
public class KafkaMeasurementPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaMeasurementPublisher.class);

    private final WarehouseProperties properties;
    private final Sinks.Many<Measurement> sink;

    private KafkaSender<String, String> sender;
    private Disposable subscription;

    public KafkaMeasurementPublisher(WarehouseProperties properties, Sinks.Many<Measurement> sink) {
        this.properties = properties;
        this.sink = sink;
    }

    @PostConstruct
    public void start() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.kafka().bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        sender = KafkaSender.create(SenderOptions.create(props));

        subscription = sink.asFlux()
                .concatMap(this::publish)
                .subscribe();

        log.info("kafka publisher ready (topic={})", properties.kafka().topic());
    }

    private Mono<Void> publish(Measurement m) {
        String value = m.warehouseId() + ";" + m.sensorId() + ";"
                + m.type() + ";" + m.value() + ";" + m.timestamp();
        var record = new ProducerRecord<String, String>(
                properties.kafka().topic(),
                m.warehouseId() + ":" + m.sensorId(),
                value
        );
        return sender.send(Mono.just(SenderRecord.create(record, m.sensorId())))
                .doOnNext(r -> {
                    if (r.exception() != null) {
                        log.error("send failed for {}", r.correlationMetadata(), r.exception());
                    }
                })
                .onErrorResume(e -> {
                    log.error("kafka send error", e);
                    return Mono.empty();
                })
                .then();
    }

    @PreDestroy
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        if (sender != null) {
            sender.close();
        }
    }
}
