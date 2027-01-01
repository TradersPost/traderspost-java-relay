package io.traderspost.relay;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * How long things last. Shorter in the tests, which can also put the clock ahead.
 *
 * @param linger how long a connection to TradersPost stays when the last device left. A page that is loaded again, or a short loss, then costs
 *     nothing.
 * @param claimLasts a process that dies without a word keeps its people this long. Then another process goes on.
 * @param claimEvery how often the claim is made again
 * @param checkEvery how long a process goes on with a sign-in that ended in another one
 */
record Times(Clock clock, Duration linger, Duration claimLasts, Duration claimEvery, Duration checkEvery) {
    static final Duration SIGN_IN = Duration.ofMinutes(10);
    static final Duration SESSION = Duration.ofDays(30);
    /** TradersPost deletes an app that nobody signed in to for 30 days. */
    static final Duration REGISTERED = Duration.ofDays(29);
    /** A token that ends this soon is renewed first. */
    static final Duration RENEW_BEFORE = Duration.ofMinutes(1);
    /** A call to TradersPost. */
    static final Duration CALL = Duration.ofSeconds(30);
    /** A question to the store. */
    static final Duration STORE = Duration.ofSeconds(10);
    /** A renewal is one call, a look in the store and a few tries to save, and no other process renews meanwhile. */
    static final Duration RENEWAL = CALL.plus(STORE.multipliedBy(4));

    static final Times USUAL = new Times(
            Clock.systemUTC(),
            Duration.ofSeconds(30),
            Duration.ofMinutes(1),
            Duration.ofSeconds(15),
            Duration.ofMinutes(1));

    Instant now() {
        return clock.instant();
    }

    Instant in(Duration time) {
        return now().plus(time);
    }

    /** For a time that was taken with {@link System#nanoTime}. */
    static Duration since(long nanoTime) {
        return Duration.ofNanos(System.nanoTime() - nanoTime);
    }
}
