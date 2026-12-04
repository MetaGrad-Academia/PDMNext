package com.backend.controller;

import com.backend.dto.MockIngestResponse;
import com.backend.service.MockIngestService;
import io.swagger.v3.oas.annotations.Operation;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/mock")
public class MockIngestController {

    private final MockIngestService service;

    public MockIngestController(MockIngestService service) {
        this.service = service;
    }

    @Operation(summary = "Insert unique mock data into all pdm_core tables", description = "Creates one linked row per table per set, using PostgreSQL identity sequences for "
            + "unique mock business keys. Defaults to 500 sets; count must be between 1 and 1000. "
            + "The entire batch rolls back on failure. Existing rows and public.vehicle are untouched. "
            + "Requires the schema to be installed and POSTGRES_PASSWORD configured. This endpoint "
            + "is always enabled and should not be exposed to untrusted callers.")
    @PostMapping("/ingest")
    public ResponseEntity<MockIngestResponse> ingest(@RequestParam(defaultValue = "500") int count) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.ingest(count));
    }
}
