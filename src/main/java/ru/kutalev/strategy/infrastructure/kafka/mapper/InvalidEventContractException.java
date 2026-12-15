package ru.kutalev.strategy.infrastructure.kafka.mapper;

public class InvalidEventContractException extends RuntimeException {

    public InvalidEventContractException(String message) {
        super(message);
    }

    public InvalidEventContractException(String message, Throwable cause) {
        super(message, cause);
    }
}
