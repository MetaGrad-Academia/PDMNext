package com.backend.kafka;

import com.backend.entity.PartByModule;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public record PartByModuleEvent(
                String eventId,
                String eventType,
                Instant publishedAt,
                String moduleNumber,
                String positionNumber,
                String bomNumber,
                String bomVersion,
                String moduleName,
                String partName,
                String partNumber,
                String partRevision,
                BigDecimal quantity,
                String unitOfMeasure,
                LocalDate validFrom,
                LocalDate validTo) {
        public static PartByModuleEvent from(PartByModule part) {
                return new PartByModuleEvent(
                                part.key().moduleNumber()
                                                + ":"
                                                + part.key().positionNumber(),
                                "PART_SNAPSHOT",
                                Instant.now(),
                                part.key().moduleNumber(),
                                part.key().positionNumber(),
                                part.bomNumber(),
                                part.bomVersion(),
                                part.moduleName(),
                                part.partName(),
                                part.partNumber(),
                                part.partRevision(),
                                part.quantity(),
                                part.unitOfMeasure(),
                                part.validFrom(),
                                part.validTo());
        }
}