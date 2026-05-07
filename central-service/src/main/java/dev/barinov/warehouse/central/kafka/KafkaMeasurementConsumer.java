package dev.barinov.warehouse.central.kafka;

import dev.barinov.warehouse.central.alarm.AlarmEvaluator;
import dev.barinov.warehouse.central.config.CentralProperties;
import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.SensorType;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@Component
public class KafkaMeasurementConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaMeasurementConsumer.class);

    private final CentralProperties properties;
    private final AlarmEvaluator evaluator;
    private Disposable subscription;

    public KafkaMeasurementConsumer(CentralProperties properties, AlarmEvaluator evaluator) {
        this.properties = properties;
        this.evaluator = evaluator;
    }

    @PostConstruct
    public void start() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.kafka().bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, properties.kafka().groupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        ReceiverOptions<String, String> options = ReceiverOptions
                .<String, String>create(props)
                .subscription(Set.of(properties.kafka().topic()));

        subscription = KafkaReceiver.create(options)
                .receive()
                .doOnNext(r -> {
                    try {
                        evaluator.evaluate(parse(r.value()));
                    } catch (RuntimeException e) {
                        log.warn("skip bad payload: {}", r.value(), e);
                    } finally {
                        r.receiverOffset().acknowledge();
                    }
                })
                .subscribe();

        log.info("subscribed to {}", properties.kafka().topic());
    }

    private static Measurement parse(String s) {
        String[] p = s.split(";", -1);
        return new Measurement(p[0], p[1], SensorType.valueOf(p[2]),
                Double.parseDouble(p[3]), Instant.parse(p[4]));
    }

    @PreDestroy
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
    }
}
