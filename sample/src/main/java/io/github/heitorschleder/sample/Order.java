package io.github.heitorschleder.sample;

import java.time.Instant;
import java.util.UUID;

public record Order(UUID id, String item, int quantity, Instant createdAt) {}
