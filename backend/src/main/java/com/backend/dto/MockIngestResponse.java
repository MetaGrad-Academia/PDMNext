package com.backend.dto;

import java.util.Map;

public record MockIngestResponse(
                int setsCreated,
                int totalRowsInserted,
                Map<String, Integer> rowsInserted) {
}
