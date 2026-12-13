package com.gabrielfeijo.hookroute.infrastructure.persistence;

import com.gabrielfeijo.hookroute.domain.DeliveryAttemptStatus;
import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

@Converter
public class DeliveryAttemptStatusConverter implements AttributeConverter<DeliveryAttemptStatus, String> {
    @Override
    public String convertToDatabaseColumn(DeliveryAttemptStatus attribute) {
        return attribute == null ? null : attribute.value();
    }

    @Override
    public DeliveryAttemptStatus convertToEntityAttribute(String dbData) {
        return dbData == null ? null : DeliveryAttemptStatus.fromValue(dbData);
    }
}
