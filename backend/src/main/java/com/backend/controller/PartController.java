package com.backend.controller;

import com.backend.entity.PartByModule;
import com.backend.service.PartService;
import io.swagger.v3.oas.annotations.Operation;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/parts")
public class PartController {

    private final PartService service;

    public PartController(PartService service) {
        this.service = service;
    }

    @Operation(summary = "Publish all repository parts to the configured Kafka topic", description = "Scans the entire Cassandra parts table and returns the published count after Kafka "
            + "acknowledges every record. Stops on the first publish failure; already published records "
            + "are not rolled back. Repeating the request publishes the records again.")
    @PostMapping("/publish")
    public CompletableFuture<PublishResponse> publishAll() {
        return service.publishAll().thenApply(PublishResponse::new);
    }

    public record PublishResponse(int publishedCount) {
    }

    @GetMapping("/module/{moduleNumber}")
    public List<PartByModule> getByModule(
            @PathVariable String moduleNumber) {

        return service.getPartsByModule(moduleNumber);
    }

    @GetMapping("/{moduleNumber}/{positionNumber}")
    public ResponseEntity<PartByModule> getPart(
            @PathVariable String moduleNumber,
            @PathVariable String positionNumber) {

        return service.getPart(moduleNumber, positionNumber)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping
    public PartByModule create(
            @RequestBody PartByModule part) {

        return service.save(part);
    }

    @DeleteMapping("/{moduleNumber}/{positionNumber}")
    public ResponseEntity<Void> delete(
            @PathVariable String moduleNumber,
            @PathVariable String positionNumber) {

        service.delete(moduleNumber, positionNumber);

        return ResponseEntity.noContent().build();
    }
}