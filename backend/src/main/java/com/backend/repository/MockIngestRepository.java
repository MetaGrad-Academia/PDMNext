package com.backend.repository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

@Repository
public class MockIngestRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final String insertSql;

    public MockIngestRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            @Value("classpath:sql/mock-ingest.sql") Resource sqlResource) throws IOException {
        this.jdbcTemplate = jdbcTemplate;
        this.insertSql = sqlResource.getContentAsString(StandardCharsets.UTF_8);
    }

    public Map<String, Integer> insertMockSets(int count) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        jdbcTemplate.query(insertSql, Map.of("count", count), rs -> {
            counts.put(rs.getString("table_name"), rs.getInt("inserted_count"));
        });
        return counts;
    }
}
