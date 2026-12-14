package com.internship.testcontainers_postgres_manager.exception;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.MessageSourceResolvable;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.ObjectError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.async.AsyncRequestNotUsableException;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import com.internship.testcontainers_postgres_manager.dto.ApiErrorResponse;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import tools.jackson.databind.exc.InvalidFormatException;

/**
 * One central place that turns every failure into the contract's error JSON.
 * Controllers and services just throw; they never build error responses.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    // Our own errors: limit reached, Docker failure, sandbox not found...
    @ExceptionHandler(ApiException.class)
    public ResponseEntity<ApiErrorResponse> handleApiException(ApiException ex, HttpServletRequest request) {
        if (ex.getStatus().is5xxServerError()) {
            log.error("Server error: {}", ex.getMessage(), ex);
        }
        return build(ex.getStatus().value(), ex.getCode(), ex.getMessage(), request);
    }

    // @Valid failed: for example a blank name
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidation(MethodArgumentNotValidException ex,
            HttpServletRequest request) {
        String message = ex.getBindingResult().getFieldErrors().stream()
                .map(ObjectError::getDefaultMessage)
                .filter(m -> m != null && !m.isBlank())
                .collect(Collectors.joining("; "));
        if (message.isBlank()) {
            message = ex.getBindingResult().getAllErrors().stream()
                    .map(ObjectError::getDefaultMessage)
                    .filter(m -> m != null && !m.isBlank())
                    .collect(Collectors.joining("; "));
        }
        if (message.isBlank()) {
            message = "Validation failed";
        }
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR", message, request);
    }

    // Method parameter / query parameter validation failed
    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodValidation(HandlerMethodValidationException ex,
            HttpServletRequest request) {
        String message = ex.getAllErrors().stream()
                .map(MessageSourceResolvable::getDefaultMessage)
                .filter(m -> m != null && !m.isBlank())
                .collect(Collectors.joining("; "));
        if (message.isBlank()) {
            message = "Validation failed";
        }
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR", message, request);
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ApiErrorResponse> handleConstraintViolation(ConstraintViolationException ex,
            HttpServletRequest request) {
        String message = ex.getConstraintViolations().stream()
                .map(ConstraintViolation::getMessage)
                .filter(m -> m != null && !m.isBlank())
                .collect(Collectors.joining("; "));
        if (message.isBlank()) {
            message = "Validation failed";
        }
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR", message, request);
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    public ResponseEntity<ApiErrorResponse> handleMissingParam(MissingServletRequestParameterException ex,
            HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR",
                "Missing required parameter '" + ex.getParameterName() + "'", request);
    }

    // Body missing, invalid JSON, or invalid enum/field format
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiErrorResponse> handleUnreadableBody(HttpMessageNotReadableException ex,
            HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR", describeUnreadableBody(ex), request);
    }

    // A query parameter has the wrong type, for example ?limit=abc
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ApiErrorResponse> handleTypeMismatch(MethodArgumentTypeMismatchException ex,
            HttpServletRequest request) {
        Class<?> requiredType = ex.getRequiredType();
        String message = "Invalid value for parameter '" + ex.getName() + "'";
        if (requiredType != null && requiredType.isEnum()) {
            message += "; allowed values: " + enumValues(requiredType);
        }
        return build(HttpStatus.BAD_REQUEST.value(), "VALIDATION_ERROR", message, request);
    }

    // A client closed a live stream while we were writing to it: normal, nothing to answer
    @ExceptionHandler(AsyncRequestNotUsableException.class)
    public void handleClientGone(AsyncRequestNotUsableException ex) {
        log.debug("Client closed the event stream: {}", ex.getMessage());
    }

    // Safety net for everything else
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpected(Exception ex, HttpServletRequest request) {
        // Spring's own web errors (wrong URL = 404, wrong method = 405) must keep their status
        if (ex instanceof ErrorResponse springError) {
            int status = springError.getStatusCode().value();
            HttpStatus known = HttpStatus.resolve(status);
            String code = (known != null) ? known.name() : "HTTP_ERROR";
            String detail = springError.getBody().getDetail();
            return build(status, code, detail != null ? detail : "Request could not be processed", request);
        }

        log.error("Unexpected error", ex);
        // Generic message: internal details are never sent to the client
        return build(HttpStatus.INTERNAL_SERVER_ERROR.value(), "INTERNAL_ERROR", "An unexpected error occurred",
                request);
    }

    private static String describeUnreadableBody(HttpMessageNotReadableException ex) {
        Throwable cause = ex.getCause();
        while (cause != null) {
            if (cause instanceof InvalidFormatException ife && ife.getTargetType() != null
                    && ife.getTargetType().isEnum()) {
                return "Invalid value '" + ife.getValue() + "'; allowed values: "
                        + enumValues(ife.getTargetType());
            }
            cause = cause.getCause();
        }
        return "Request body is missing or is not valid JSON";
    }

    private static String enumValues(Class<?> enumType) {
        return Arrays.stream(enumType.getEnumConstants())
                .map(Object::toString)
                .collect(Collectors.joining(", "));
    }

    // One place that builds the contract's error JSON
    private ResponseEntity<ApiErrorResponse> build(int status, String code, String message,
            HttpServletRequest request) {
        ApiErrorResponse body = new ApiErrorResponse(Instant.now().truncatedTo(ChronoUnit.SECONDS), status, code,
                message, request.getRequestURI());
        // Always JSON, even if the client asked for text/event-stream
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(body);
    }
}
