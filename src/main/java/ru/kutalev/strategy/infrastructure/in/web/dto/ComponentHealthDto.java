package ru.kutalev.strategy.infrastructure.in.web.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ComponentHealthDto(
        String status,
        String details
) {
}
