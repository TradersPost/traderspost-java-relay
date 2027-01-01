package io.traderspost.relay;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.slf4j.Logger;

/** Knows the sign-ins. They are in the store, and those that this process used are here too. */
final class Sessions {
    private final Map<String, Session> known = new ConcurrentHashMap<>();
    private final Api api;
    private final Vault vault;
    private final Times times;
    private final Logger log;
    /** Told when a sign-in is over, or not wanted here any more. */
    private final Consumer<Session> left;

    Sessions(Api api, Vault vault, Times times, Logger log, Consumer<Session> left) {
        this.api = api;
        this.vault = vault;
        this.times = times;
        this.log = log;
        this.left = left;
    }

    /** Who sent the request. It is a 401 when nobody is signed in. */
    Session of(Request request) {
        var header = request.header("Authorization").orElse("");
        var scheme = "Bearer ";
        if (!header.regionMatches(true, 0, scheme, 0, scheme.length())) {
            throw Refused.nobody();
        }

        return find(Secret.hash(header.substring(scheme.length()).strip()), false)
                .orElseThrow(Refused::nobody);
    }

    /** A sign-in by its key. What this process knows is compared with the store once a minute, or {@code now}. */
    Optional<Session> find(String key, boolean now) {
        var who = known.get(key);
        if (who != null && who.ended()) {
            drop(who);

            return Optional.empty();
        }
        if (who != null && !now && times.now().isBefore(who.checked.plus(times.checkEvery()))) {
            return Optional.of(who);
        }
        Optional<Saved> is;
        try {
            is = vault.load("session/" + key, Saved.class);
        } catch (StoreFailed failed) {
            if (who == null) {
                throw failed;
            }
            log.warn("The store did not say whether a sign-in still counts, so it does: {}", failed.getMessage());

            return Optional.of(who);
        }
        if (is.isEmpty() && who != null) {
            drop(who);
        }

        return is.map(saved -> remember(key, saved));
    }

    /** Makes the one session of this process for a sign-in. Two would renew the same token. */
    Session remember(String key, Saved is) {
        for (var one : known.values()) {
            if (one.ended()) {
                Thread.startVirtualThread(() -> drop(one)); // it can wait for who looks the person up
            }
        }
        var who = known.computeIfAbsent(key, ignored -> new Session(key, is, api, vault, times, log));
        who.checked = times.now();

        return who;
    }

    /** Ends a sign-in, here and in the store. The other processes find out within a minute. */
    void forget(Session who) {
        for (var key : new String[] {who.at(), who.personAt()}) {
            try {
                vault.delete(key);
            } catch (StoreFailed failed) {
                log.warn("A sign-in that is over is still in the store: {}", failed.getMessage());
            }
        }
        drop(who);
    }

    /** Ends a sign-in in this process. */
    void drop(Session who) {
        known.remove(who.key, who);
        left.accept(who);
    }

    /** Those that this process knows, by their key in the store. */
    Map<String, Session> known() {
        return known.values().stream().collect(Collectors.toMap(Session::at, who -> who));
    }
}
