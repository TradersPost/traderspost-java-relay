package io.traderspost.relay;

import io.traderspost.TradersPostException;
import io.traderspost.TradersPostOAuthException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;

/** A device that is signed in, as this process knows it. The store has the truth. */
final class Session {
    private static final int SAVE_TRIES = 3;
    private static final int SAVE_WAIT_MS = 500;
    private static final int TOO_MANY_REQUESTS = 429;

    final String key;
    final Instant ends;
    final List<String> scopes;
    /** When it was last compared with the store. */
    volatile Instant checked;

    /** Held while the person is looked up, and for the two that follow. A sign-in that is over joins nobody. */
    final ReentrantLock joining = new ReentrantLock();

    Member member;
    boolean over;

    private final Api api;
    private final Vault vault;
    private final Times times;
    private final Logger log;
    private Tokens tokens;
    /** The renewal that is under way, or null. */
    private CompletableFuture<Tokens> renewal;

    Session(String key, Saved is, Api api, Vault vault, Times times, Logger log) {
        this.key = key;
        this.ends = is.ends();
        this.scopes = is.tokens().scopes();
        this.tokens = is.tokens();
        this.checked = times.now();
        this.api = api;
        this.vault = vault;
        this.times = times;
        this.log = log;
    }

    /** The key in the store. */
    String at() {
        return "session/" + key;
    }

    /** The key in the store of who it is. */
    String personAt() {
        return "person/" + key;
    }

    boolean ended() {
        return !ends.isAfter(times.now());
    }

    /**
     * The token for TradersPost, renewed when it is about to end. All who ask meanwhile share one renewal, and it goes on when they give up.
     * After a renewal the access token from before works until its own end, so another process can go on with it.
     */
    String accessToken() {
        CompletableFuture<Tokens> shared;
        synchronized (this) {
            if (!tokens.aboutToEnd(times.now())) {
                return tokens.access();
            }
            if (renewal == null) {
                renewal = new CompletableFuture<>();
                Thread.ofVirtual().name("traderspost-relay-renewal").start(this::renew);
            }
            shared = renewal;
        }
        try {
            return shared.get().access();
        } catch (ExecutionException failed) {
            throw failed.getCause() instanceof Refused no && no.status() == 401
                    ? Refused.signInEnded()
                    : Refused.notReady();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw Refused.notReady();
        }
    }

    private void renew() {
        Tokens renewed = null;
        RuntimeException failure = null;
        try {
            renewed = vault.alone("renew/" + key, Times.RENEWAL, this::renewed);
        } catch (RuntimeException failed) {
            failure = failed;
            if (!(failed instanceof Refused)) {
                log.warn("A token was not renewed, and is tried again", failed);
            }
        }
        CompletableFuture<Tokens> shared;
        synchronized (this) {
            shared = renewal;
            renewal = null;
            tokens = renewed == null ? tokens : renewed;
        }
        if (failure == null) {
            shared.complete(renewed);
        } else {
            shared.completeExceptionally(failure);
        }
    }

    private Tokens renewed() {
        var now = vault.load(at(), Saved.class).orElseThrow(Refused::signInEnded);
        if (!now.tokens().aboutToEnd(times.now())) {
            return now.tokens(); // another process renewed it
        }
        if (now.tokens().refresh() == null) {
            throw Refused.signInEnded();
        }
        var renewed = now.with(ask(now));
        save(renewed);

        return renewed.tokens();
    }

    private Tokens ask(Saved now) {
        try {
            return Tokens.of(api.oauth(now.app()).refresh(now.tokens().refresh()));
        } catch (TradersPostException failed) {
            var status = failed.getStatus();
            if (failed instanceof TradersPostOAuthException
                    && status >= 400
                    && status < 500
                    && status != TOO_MANY_REQUESTS) {
                try {
                    vault.delete(at());
                } catch (StoreFailed gone) {
                    log.warn("A sign-in that is over is still in the store: {}", gone.getMessage());
                }
                throw Refused.signInEnded();
            }
            // It is tried again at the next call. When TradersPost did renew it and only the answer was lost, that ends
            // the sign-in, which
            // nobody could have used any more. When it did not, such as while it was down, nobody is signed out.
            log.warn("A token was not renewed, and is tried again: {}", failed.getMessage());
            throw Refused.notReady();
        }
    }

    /** Keeps the new tokens. Without it the sign-in ends with this process, so it tries more than once. */
    private void save(Saved renewed) {
        for (var tries = 1; ; tries++) {
            try {
                vault.save(at(), renewed, ends);

                return;
            } catch (StoreFailed failed) {
                if (tries == SAVE_TRIES) {
                    log.error("New tokens were not saved, so somebody has to sign in again later", failed);

                    return;
                }
            }
            try {
                Thread.sleep(SAVE_WAIT_MS);
            } catch (InterruptedException never) {
                Thread.currentThread().interrupt(); // nothing interrupts the thread of a renewal
            }
        }
    }
}
