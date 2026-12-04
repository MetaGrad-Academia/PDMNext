package com.backend.service;

import com.backend.entity.PartByModule;
import com.backend.entity.PartByModuleKey;
import com.backend.kafka.PartKafkaPublisher;
import com.backend.repository.PartByModuleRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

@Service
public class PartService {

    private static final Logger log = LoggerFactory.getLogger(PartService.class);

    private final PartByModuleRepository repository;
    private final PartKafkaPublisher publisher;

    public PartService(PartByModuleRepository repository, PartKafkaPublisher publisher) {
        this.repository = repository;
        this.publisher = publisher;
    }

    public CompletableFuture<Integer> publishAll() {
        CompletableFuture<Integer> result = CompletableFuture.completedFuture(0);

        for (PartByModule part : repository.findAll()) {
            result = result.thenCompose(count -> publisher.publish(part).thenApply(ignored -> count + 1));
        }

        return result.whenComplete((count, error) -> {
            if (error != null) {
                log.error("Failed to publish repository parts to Kafka; some parts may already have been published",
                        error);
            }
        });
    }

    public List<PartByModule> getPartsByModule(String moduleNumber) {
        return repository.findByModuleNumber(moduleNumber);
    }

    public Optional<PartByModule> getPart(
            String moduleNumber,
            String positionNumber) {

        return repository.findById(
                new PartByModuleKey(moduleNumber, positionNumber));
    }

    public PartByModule save(PartByModule part) {
        return repository.save(part);
    }

    public void delete(
            String moduleNumber,
            String positionNumber) {

        repository.deleteById(
                new PartByModuleKey(moduleNumber, positionNumber));
    }
}