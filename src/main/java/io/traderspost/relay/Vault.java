package io.traderspost.relay;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;

/**
 * Encrypts what goes into the store, with AES-256-GCM. The key of a value is sealed with it, so nobody who can write to the store can put the
 * sign-in of one person in the place of another. When it ends is sealed too, for a store that gives a value for too long.
 */
final class Vault {
    private static final int SHORTEST_SECRET = 32;
    private static final int NONCE = 12;
    private static final int TAG_BITS = 128;
    private static final Duration ASK_AGAIN = Duration.ofMillis(200);

    private final Store store;
    private final SecretKeySpec key;
    private final Times times;
    private final Logger log;
    private final ExecutorService asking = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("traderspost-relay-store").factory());

    Vault(Store store, String secret, Times times, Logger log) {
        if (store == null) {
            store = new MemoryStore();
            secret = Secret.make();
        }
        if (secret == null || secret.length() < SHORTEST_SECRET) {
            throw new IllegalArgumentException(
                    "A store needs a secret of 32 characters or more, such as what `openssl rand -hex 32` prints.");
        }
        this.store = store;
        this.key = new SecretKeySpec(
                Secret.key(secret.getBytes(StandardCharsets.UTF_8), "traderspost server store"), "AES");
        this.times = times;
        this.log = log;
    }

    void save(String key, Object value, Instant ends) {
        var raw = Json.bytes(value);
        var plain = ByteBuffer.allocate(Long.BYTES + raw.length)
                .putLong(ends.getEpochSecond())
                .put(raw)
                .array();
        var nonce = new byte[NONCE];
        Secret.RANDOM.nextBytes(nonce);
        try {
            var sealed = cipher(Cipher.ENCRYPT_MODE, nonce, key).doFinal(plain);
            var all = ByteBuffer.allocate(NONCE + sealed.length)
                    .put(nonce)
                    .put(sealed)
                    .array();
            ask(() -> {
                store.put(key, all, ends);
                return true;
            });
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Nothing when there is no value. One that was sealed with another secret counts as none, so that people sign in again. */
    <T> Optional<T> load(String key, Class<T> type) {
        var sealed = ask(() -> store.get(key)).orElse(new byte[0]);
        if (sealed.length == 0) {
            return Optional.empty();
        }
        try {
            var plain = ByteBuffer.wrap(cipher(Cipher.DECRYPT_MODE, sealed, key)
                    .doFinal(sealed, NONCE, Math.max(0, sealed.length - NONCE)));
            if (times.now().getEpochSecond() >= plain.getLong()) {
                return Optional.empty();
            }

            return Optional.of(Json.MAPPER.readValue(plain.array(), Long.BYTES, plain.remaining(), type));
        } catch (GeneralSecurityException | IllegalArgumentException | IOException unreadable) {
            log.warn("Something in the store was saved with another secret or version, and is left out.");

            return Optional.empty();
        }
    }

    /** Loads a value that works once. */
    <T> Optional<T> take(String key, Class<T> type) {
        return load(key, type).filter(ignored -> delete(key));
    }

    boolean delete(String key) {
        return ask(() -> store.delete(key));
    }

    List<String> keys(String prefix) {
        return ask(() -> store.keys(prefix));
    }

    boolean claim(String key, String holder, Duration lasts) {
        return ask(() -> store.claim(key, holder, lasts));
    }

    void giveBack(String key, String holder) {
        try {
            claim(key, holder, Duration.ZERO);
        } catch (StoreFailed failed) {
            log.warn("A claim was not given back, and runs out by itself: {}", failed.getMessage());
        }
    }

    /** Does something while no other process does the same, once the other one has finished. */
    <T> T alone(String key, Duration lasts, Supplier<T> work) {
        var holder = Secret.make();
        var started = System.nanoTime();
        while (!claim(key, holder, lasts)) {
            if (Times.since(started).compareTo(lasts.multipliedBy(2)) > 0) {
                throw new StoreFailed(new TimeoutException("Another process does not give " + key + " back."));
            }
            try {
                Thread.sleep(ASK_AGAIN);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new StoreFailed(interrupted);
            }
        }

        try {
            return work.get();
        } finally {
            giveBack(key, holder);
        }
    }

    private Cipher cipher(int mode, byte[] nonce, String at) throws GeneralSecurityException {
        var cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key, new GCMParameterSpec(TAG_BITS, nonce, 0, NONCE));
        cipher.updateAAD(at.getBytes(StandardCharsets.UTF_8));

        return cipher;
    }

    /** In a thread of its own, so that a store that hangs holds nobody up, and one that is asked is not stopped halfway with who asked. */
    private <T> T ask(Callable<T> question) {
        var asked = asking.submit(question);
        try {
            return asked.get(Times.STORE.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failed) {
            throw new StoreFailed(failed.getCause());
        } catch (TimeoutException late) {
            asked.cancel(true);
            throw new StoreFailed(late);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new StoreFailed(interrupted);
        }
    }
}
