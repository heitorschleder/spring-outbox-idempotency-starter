package io.github.heitorschleder.reliability.idempotency.web;

import io.github.heitorschleder.reliability.idempotency.IdempotencyException;
import java.net.URI;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Answers idempotency errors with RFC 9457 problem details (409 conflict or in progress, 400 invalid key). */
@RestControllerAdvice
// Ahead of application advice: a catch-all @ExceptionHandler(Exception.class) would otherwise turn these into 500s.
// Applications that want their own mapping set reliability.idempotency.web.problem-details=false.
@Order(Ordered.HIGHEST_PRECEDENCE)
public class IdempotencyProblemHandler {

    @ExceptionHandler(IdempotencyException.class)
    ProblemDetail handle(IdempotencyException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.valueOf(e.status()), e.getMessage());
        problem.setType(URI.create("urn:problem:" + e.type()));
        problem.setTitle(e.title());
        return problem;
    }
}
