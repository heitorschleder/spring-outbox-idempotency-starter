package io.github.heitorschleder.reliability.idempotency.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.heitorschleder.reliability.autoconfigure.ReliabilityAutoConfiguration;
import io.github.heitorschleder.reliability.idempotency.IdempotencyKeyConflictException;
import io.github.heitorschleder.reliability.idempotency.IdempotentResponse;
import io.github.heitorschleder.reliability.idempotency.InvalidIdempotencyKeyException;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.mock.web.MockServletContext;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.bind.annotation.RestController;

class IdempotencyProblemHandlerTest {

    @RestController
    static class TestController {
        @GetMapping("/conflict")
        String conflict() {
            throw new IdempotencyKeyConflictException("k1");
        }

        @GetMapping("/invalid")
        String invalid() {
            throw new InvalidIdempotencyKeyException("Idempotency-Key is required");
        }

        @GetMapping("/first")
        ResponseEntity<String> first() {
            return IdempotentResponses.toResponseEntity(new IdempotentResponse(201, "{\"id\":1}", false));
        }

        @GetMapping("/replayed")
        ResponseEntity<String> replayed() {
            return IdempotentResponses.toResponseEntity(new IdempotentResponse(201, "{\"id\":1}", true));
        }
    }

    final MockMvc mvc = MockMvcBuilders.standaloneSetup(new TestController())
            .setControllerAdvice(new IdempotencyProblemHandler())
            .build();

    @Test
    void conflictBecomes409Problem() throws Exception {
        mvc.perform(get("/conflict"))
                .andExpect(status().isConflict())
                .andExpect(header().string("Content-Type", "application/problem+json"))
                .andExpect(jsonPath("$.type").value("urn:problem:idempotency-key-conflict"))
                .andExpect(jsonPath("$.title").value("Idempotency key reused"))
                .andExpect(jsonPath("$.detail").value("Idempotency-Key k1 was already used with a different request"));
    }

    @Test
    void invalidKeyBecomes400() throws Exception {
        mvc.perform(get("/invalid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("urn:problem:invalid-idempotency-key"))
                .andExpect(jsonPath("$.detail").value("Idempotency-Key is required"));
    }

    @Test
    void replayedResponseHasHeader() throws Exception {
        mvc.perform(get("/replayed"))
                .andExpect(status().isCreated())
                .andExpect(header().string("Idempotent-Replayed", "true"))
                .andExpect(header().string("Content-Type", "application/json"))
                .andExpect(content().string("{\"id\":1}"));
    }

    @Test
    void firstResponseHasNoHeader() throws Exception {
        mvc.perform(get("/first"))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("Idempotent-Replayed"))
                .andExpect(content().string("{\"id\":1}"));
    }

    @RestControllerAdvice
    static class CatchAllAdvice {
        @ExceptionHandler(Exception.class)
        ResponseEntity<String> any(Exception e) {
            return ResponseEntity.internalServerError().body("catch-all");
        }
    }

    @Test
    void winsOverApplicationCatchAllAdvice() throws Exception {
        try (var context = new AnnotationConfigWebApplicationContext()) {
            context.setServletContext(new MockServletContext());
            // The application's advice registers first, as user beans do before auto-configuration.
            context.register(CatchAllAdvice.class, IdempotencyProblemHandler.class, TestController.class,
                    org.springframework.web.servlet.config.annotation.DelegatingWebMvcConfiguration.class);
            context.refresh();
            MockMvc app = MockMvcBuilders.webAppContextSetup(context).build();

            app.perform(get("/conflict"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.type").value("urn:problem:idempotency-key-conflict"));
        }
    }

    @Test
    void handlerRegisteredInServletAppsUnlessDisabled() {
        var runner = new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class, ReliabilityAutoConfiguration.class))
                .withPropertyValues("spring.datasource.url=jdbc:postgresql://localhost:1/unused");
        runner.run(context -> assertThat(context).hasSingleBean(IdempotencyProblemHandler.class));
        runner.withPropertyValues("reliability.idempotency.web.problem-details=false")
                .run(context -> assertThat(context).doesNotHaveBean(IdempotencyProblemHandler.class));
    }
}
