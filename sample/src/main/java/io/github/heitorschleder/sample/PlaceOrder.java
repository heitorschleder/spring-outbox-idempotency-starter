package io.github.heitorschleder.sample;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record PlaceOrder(@NotBlank String item, @Min(1) int quantity) {}
