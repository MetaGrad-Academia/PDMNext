package com.backend.service;

import com.backend.dto.MockIngestResponse;
import com.backend.repository.MockIngestRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

@Service
public class MockIngestService {

    private static final Logger log = LoggerFactory.getLogger(MockIngestService.class);

    private final MockIngestRepository repository;

    public MockIngestService(MockIngestRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public MockIngestResponse ingest(int count) {
        if (count < 1 || count > 1000) {
            log.warn("Rejected mock ingestion count {}; allowed range is 1 to 1000", count);
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "count must be between 1 and 1000");
        }

        Map<String, Integer> counts;
        try {
            counts = repository.insertMockSets(count);
        } catch (DataAccessException error) {
            log.error("Mock ingestion failed; the entire batch will be rolled back", error);
            throw error;
        }

        if (counts.size() != 14 || counts.values().stream().anyMatch(inserted -> inserted != count)) {
            log.error("Unexpected mock ingestion counts {}; rolling back the entire batch", counts);
            throw new IllegalStateException("Every pdm_core table must receive the requested number of rows");
        }

        int total = counts.values().stream().mapToInt(Integer::intValue).sum();
        log.info("Inserted {} unique mock sets ({} rows) into pdm_core", count, total);
        return new MockIngestResponse(count, total, Map.copyOf(counts));
    }
}
