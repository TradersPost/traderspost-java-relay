package io.traderspost.relay;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** A store in memory that can be looked into, that takes a moment as a database does, and that can fail. */
final class OpenStore implements Store {
    final Map<String, byte[]> values = new ConcurrentHashMap<>();
    volatile boolean broken;
    private final MemoryStore inner = new MemoryStore();

    @Override
    public Optional<byte[]> get(String key) throws Exception {
        pause();

        return inner.get(key);
    }

    @Override
    public void put(String key, byte[] value, Instant ends) throws Exception {
        pause();
        values.put(key, value);
        inner.put(key, value, ends);
    }

    @Override
    public boolean delete(String key) throws Exception {
        pause();

        return inner.delete(key);
    }

    @Override
    public List<String> keys(String prefix) throws Exception {
        pause();

        return inner.keys(prefix);
    }

    @Override
    public boolean claim(String key, String holder, Duration lasts) throws Exception {
        pause();

        return inner.claim(key, holder, lasts);
    }

    private void pause() throws Exception {
        Thread.sleep(1);
        if (broken) {
            throw new IOException("gone");
        }
    }
}
