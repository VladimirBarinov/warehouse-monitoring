package dev.barinov.warehouse.central.kafka;

import dev.barinov.warehouse.central.alarm.AlarmEvaluator;
import dev.barinov.warehouse.central.config.CentralProperties;
import dev.barinov.warehouse.common.Measurement;
import dev.barinov.warehouse.common.MeasurementCodec;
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
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, properties.kafka().autoOffsetReset());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        ReceiverOptions<String, String> options = ReceiverOptions
                .<String, String>create(props)
                .subscription(Set.of(properties.kafka().topic()));

        subscription = KafkaReceiver.create(options)
                .receive()
                .doOnNext(r -> {
                    try {
                        Measurement m = MeasurementCodec.decode(r.value());
                        evaluator.evaluate(m);
                    } catch (IllegalArgumentException e) {
                        log.warn("skip bad payload (offset={}): {}", r.offset(), r.value(), e);
                    } finally {
                        r.receiverOffset().acknowledge();
                    }
                })
                .subscribe();

        log.info("subscribed to {}", properties.kafka().topic());
    }

    @PreDestroy
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
    }
}
