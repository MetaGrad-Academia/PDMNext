package com.backend.kafka;

import com.backend.entity.PartByModule;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class PartKafkaPublisher {

    private final KafkaTemplate<String, PartByModuleEvent> kafkaTemplate;
    private final String topic;

    public PartKafkaPublisher(
            KafkaTemplate<String, PartByModuleEvent> kafkaTemplate,
            @Value("${pdm.kafka.topic}") String topic) {

        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public CompletableFuture<Void> publish(PartByModule part) {

        PartByModuleEvent event = PartByModuleEvent.from(part);

        String kafkaKey = part.key().moduleNumber();

        return kafkaTemplate
                .send(topic, kafkaKey, event)
                .thenAccept(result -> System.out.printf(
                        "Published module=%s, position=%s, partition=%d, offset=%d%n",
                        part.key().moduleNumber(),
                        part.key().positionNumber(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()));
    }
}