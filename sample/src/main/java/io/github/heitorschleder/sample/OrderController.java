package io.github.heitorschleder.sample;

import io.github.heitorschleder.reliability.idempotency.web.IdempotentResponses;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
class OrderController {

    private final OrderService orders;

    OrderController(OrderService orders) {
        this.orders = orders;
    }

    /** A missing key is rejected by the starter with a 400 problem response. */
    @PostMapping("/orders")
    ResponseEntity<String> place(@RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody PlaceOrder request) {
        return IdempotentResponses.toResponseEntity(orders.place(idempotencyKey, request));
    }

    @GetMapping("/orders/{id}")
    ResponseEntity<OrderService.OrderView> find(@PathVariable UUID id) {
        return ResponseEntity.of(orders.find(id));
    }
}
