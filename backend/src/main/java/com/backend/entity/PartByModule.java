package com.backend.entity;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.math.BigDecimal;
import java.time.LocalDate;

@Table("parts_by_module")
public record PartByModule(

                @PrimaryKey PartByModuleKey key,

                @Column("bom_number") String bomNumber,

                @Column("bom_version") String bomVersion,

                @Column("module_name") String moduleName,

                @Column("part_name") String partName,

                @Column("part_number") String partNumber,

                @Column("part_revision") String partRevision,

                @Column("quantity") BigDecimal quantity,

                @Column("unit_of_measure") String unitOfMeasure,

                @Column("valid_from") LocalDate validFrom,

                @Column("valid_to") LocalDate validTo

) {
}