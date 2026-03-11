package com.example.orchestrator.exception;

import lombok.extern.slf4j.Slf4j;
import org.quartz.SchedulerException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;

/**
 * SchedulerExceptionHandler – global exception handler for the REST API.
 *
 * <p>Translates Quartz {@link SchedulerException}s and common runtime exceptions
 * into RFC 7807 Problem Detail responses, so clients receive structured error
 * information rather than generic 500 stack traces.
 *
 * <h2>Spring 6 / Boot 3 Problem Details</h2>
 * <p>Spring Framework 6 introduced native support for RFC 7807 Problem Details
 * via {@link ProblemDetail}.  This avoids the boilerplate of custom error DTOs.
 */
@Slf4j
@RestControllerAdvice
public class SchedulerExceptionHandler {

    /**
     * Handles Quartz {@link SchedulerException}s thrown from service methods.
     *
     * <p>Returns HTTP 500 (Internal Server Error) with a Problem Detail body.
     * In a production system you might return 409 (Conflict) for duplicate jobs,
     * 404 for jobs not found, etc.
     */
    @ExceptionHandler(SchedulerException.class)
    public ProblemDetail handleSchedulerException(SchedulerException ex) {
        log.error("Scheduler operation failed: {}", ex.getMessage(), ex);

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR,
                ex.getMessage());
        problem.setTitle("Scheduler Error");
        problem.setType(URI.create("https://example.com/errors/scheduler-error"));
        return problem;
    }

    /**
     * Handles {@link IllegalArgumentException}s (e.g. invalid cron expressions,
     * missing required fields in JobRequest).
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail handleIllegalArgument(IllegalArgumentException ex) {
        log.warn("Invalid request argument: {}", ex.getMessage());

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_REQUEST,
                ex.getMessage());
        problem.setTitle("Invalid Request");
        problem.setType(URI.create("https://example.com/errors/invalid-request"));
        return problem;
    }

    /**
     * Catch-all handler for unexpected runtime exceptions.
     */
    @ExceptionHandler(Exception.class)
    public ProblemDetail handleGenericException(Exception ex) {
        log.error("Unexpected error in scheduler controller: {}", ex.getMessage(), ex);

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "An unexpected error occurred");
        problem.setTitle("Internal Server Error");
        problem.setType(URI.create("https://example.com/errors/internal-error"));
        return problem;
    }
}
