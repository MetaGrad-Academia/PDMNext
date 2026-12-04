package com.backend.repository;

import com.backend.entity.PartByModule;
import com.backend.entity.PartByModuleKey;
import org.springframework.data.cassandra.repository.CassandraRepository;
import org.springframework.data.cassandra.repository.Query;

import java.util.List;

public interface PartByModuleRepository
                extends CassandraRepository<PartByModule, PartByModuleKey> {

        @Query("""
                        SELECT *
                        FROM parts_by_module
                        WHERE module_number = ?0
                        """)
        List<PartByModule> findByModuleNumber(String moduleNumber);
}