package io.traderspost.relay;

import java.time.Instant;

/** A sign-in as the store has it. */
record Saved(Registered app, Tokens tokens, Instant ends) {
    Saved with(Tokens renewed) {
        // The permissions stay those of the sign-in.
        return new Saved(app, new Tokens(renewed.access(), renewed.refresh(), tokens.scopes(), renewed.ends()), ends);
    }
}
