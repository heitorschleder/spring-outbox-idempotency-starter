package io.github.heitorschleder.reliability.idempotency;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.function.Supplier;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Runs a write at most once per idempotency key. The claim, the work and the stored response share one
 * transaction (joining the caller's, if any): if the work throws, nothing is remembered and a retry runs it
 * again; if it returns, every later request with the same key and fingerprint gets the same response.
 */
public class Idempotency {

    private final IdempotencyStore store;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    private final ObjectMapper canonicalJson;
    private final int maxKeyLength;

    public Idempotency(IdempotencyStore store, TransactionTemplate tx, ObjectMapper json, int maxKeyLength) {
        this.store = store;
        this.tx = tx;
        this.json = json;
        // Sort keys of Maps and of JSON trees (@RequestBody JsonNode), so field order never changes the hash.
        this.canonicalJson = json.copy()
                .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .configure(JsonNodeFeature.WRITE_PROPERTIES_SORTED, true);
        this.maxKeyLength = maxKeyLength;
    }

    /**
     * SHA-256 (hex) of {@code operation} and the JSON form of {@code request}, with map and object keys sorted, so the same
     * request always hashes the same. Pass something that names the endpoint as {@code operation}
     * (e.g. {@code "POST /orders"}) so one key cannot be replayed against another endpoint.
     */
    public String fingerprint(String operation, Object request) {
        try {
            byte[] canonical = (operation + "\n" + canonicalJson.writeValueAsString(request))
                    .getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("request could not be serialized for its fingerprint", e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    /**
     * Runs {@code work} the first time {@code key} is seen in {@code scope}; replays the stored response after that.
     *
     * @param scope who owns the key, e.g. a tenant or merchant id; use a constant for a single-tenant service
     * @throws InvalidIdempotencyKeyException when the key is null, blank or longer than the configured maximum
     * @throws IdempotencyKeyConflictException when the key was used with another fingerprint
     * @throws IdempotencyInProgressException when the key was claimed, but not completed, by a committed transaction
     */
    public IdempotentResponse execute(String scope, String key, String fingerprint, Supplier<IdempotentResult> work) {
        validate(key);
        return tx.execute(status -> switch (store.claim(scope, key, fingerprint)) {
            case Claim.Replay replay -> replay.response();
            case Claim.InProgress inProgress -> throw new IdempotencyInProgressException(key);
            case Claim.New fresh -> {
                IdempotentResult result = work.get();
                yield store.complete(scope, key, result.status(), serialize(result.body()));
            }
        });
    }

    private void validate(String key) {
        if (key == null || key.isBlank()) {
            throw new InvalidIdempotencyKeyException("Idempotency-Key is required");
        }
        if (key.length() > maxKeyLength) {
            throw new InvalidIdempotencyKeyException("Idempotency-Key must be at most " + maxKeyLength + " characters");
        }
    }

    private String serialize(Object body) {
        try {
            return json.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("response could not be serialized", e);
        }
    }
}
