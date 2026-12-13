package com.gabrielfeijo.hookroute.infrastructure.persistence;

import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

@Converter
public class WebhookEventStatusConverter implements AttributeConverter<WebhookEventStatus, String> {
    @Override
    public String convertToDatabaseColumn(WebhookEventStatus attribute) {
        return attribute == null ? null : attribute.value();
    }

    @Override
    public WebhookEventStatus convertToEntityAttribute(String dbData) {
        return dbData == null ? null : WebhookEventStatus.fromValue(dbData);
    }
}
