package io.github.heitorschleder.reliability.idempotency.web;

import io.github.heitorschleder.reliability.idempotency.IdempotentResponse;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/** Turns an {@link IdempotentResponse} into a Spring MVC response. */
public final class IdempotentResponses {

    /** Header set to {@code true} on a response that repeats an earlier one. */
    public static final String REPLAYED_HEADER = "Idempotent-Replayed";

    private IdempotentResponses() {}

    /** Status and JSON body as stored; adds {@value #REPLAYED_HEADER} on a replay. */
    public static ResponseEntity<String> toResponseEntity(IdempotentResponse response) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(response.status()).contentType(MediaType.APPLICATION_JSON);
        if (response.replayed()) {
            builder.header(REPLAYED_HEADER, "true");
        }
        return builder.body(response.body());
    }
}
