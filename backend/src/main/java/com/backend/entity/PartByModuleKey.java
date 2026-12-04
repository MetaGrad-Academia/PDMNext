package com.backend.entity;

import org.springframework.data.cassandra.core.cql.Ordering;
import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

@PrimaryKeyClass
public record PartByModuleKey(

                @PrimaryKeyColumn(name = "module_number", ordinal = 0, type = PrimaryKeyType.PARTITIONED) String moduleNumber,

                @PrimaryKeyColumn(name = "position_number", ordinal = 1, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) String positionNumber

) {
}