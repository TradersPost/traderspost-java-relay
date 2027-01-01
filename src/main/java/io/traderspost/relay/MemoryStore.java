package io.traderspost.relay;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Keeps everything in this process, and forgets it when the process ends. It is what a server uses that is given no store. */
public final class MemoryStore implements Store {
    private static final class Kept {
        private final byte[] value;
        private final Instant ends;

        Kept(byte[] value, Instant ends) {
            this.value = value;
            this.ends = ends;
        }

        boolean counts() {
            return Instant.now().isBefore(ends);
        }
    }

    private record Claimed(String holder, Instant ends) {}

    private final Map<String, Kept> values = new HashMap<>();
    private final Map<String, Claimed> claims = new HashMap<>();

    /** An empty one. */
    public MemoryStore() {}

    @Override
    public synchronized Optional<byte[]> get(String key) {
        return Optional.ofNullable(values.get(key)).filter(Kept::counts).map(one -> one.value.clone());
    }

    @Override
    public synchronized void put(String key, byte[] value, Instant ends) {
        values.values().removeIf(one -> !one.counts());
        values.put(key, new Kept(value.clone(), ends));
    }

    @Override
    public synchronized boolean delete(String key) {
        var was = values.remove(key);

        return was != null && was.counts();
    }

    @Override
    public synchronized List<String> keys(String prefix) {
        return values.entrySet().stream()
                .filter(one -> one.getKey().startsWith(prefix) && one.getValue().counts())
                .map(Map.Entry::getKey)
                .toList();
    }

    @Override
    public synchronized boolean claim(String key, String holder, Duration lasts) {
        var has = claims.get(key);
        if (has != null && !has.holder.equals(holder) && Instant.now().isBefore(has.ends)) {
            return false;
        }
        if (lasts.isPositive()) {
            claims.put(key, new Claimed(holder, Instant.now().plus(lasts)));
        } else {
            claims.remove(key);
        }

        return true;
    }
}
