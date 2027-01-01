package io.traderspost.relay;

import io.traderspost.TokenSet;
import java.time.Instant;
import java.util.List;

/**
 * The tokens of TradersPost. They leave this server only to TradersPost, and into the store only encrypted.
 *
 * @param refresh null when there is none
 * @param ends null when it does not say
 */
record Tokens(String access, String refresh, List<String> scopes, Instant ends) {
    static Tokens of(TokenSet given) {
        return new Tokens(
                given.getAccessToken(),
                given.getRefreshToken(),
                given.getScopes(),
                given.getExpiresAt().orElse(null));
    }

    boolean aboutToEnd(Instant now) {
        return ends != null && !ends.isAfter(now.plus(Times.RENEW_BEFORE));
    }

    /** Without the tokens, so that a log does not show them. */
    @Override
    public String toString() {
        return "Tokens[ends=" + ends + "]";
    }
}
