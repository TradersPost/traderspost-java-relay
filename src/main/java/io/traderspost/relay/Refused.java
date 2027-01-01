package io.traderspost.relay;

import java.util.Map;
import java.util.TreeMap;

/** An answer that says no. Throw it in code of your own: the client gets it as an error of TradersPost. */
public final class Refused extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final int status;
    private final String code;

    /**
     * Says no.
     *
     * @param status the HTTP status, such as 403
     * @param code what a program goes by, such as {@code not_this_one}
     * @param detail what a person reads
     */
    public Refused(int status, String code, String detail) {
        super(detail);
        this.status = status;
        this.code = code;
    }

    static Refused nobody() {
        return new Refused(401, "unauthorized", "Sign in first.");
    }

    static Refused signInEnded() {
        return new Refused(401, "unauthorized", "The sign-in has ended. Sign in again.");
    }

    /** Not a 401, as the client would sign out. The call was not sent. */
    static Refused notReady() {
        return new Refused(503, "not_ready", "Nothing was sent. Try again in a moment.");
    }

    /** The HTTP status. */
    public int status() {
        return status;
    }

    /** What a program goes by. */
    public String code() {
        return code;
    }

    /** As TradersPost writes it. */
    Answer answer() {
        var body = new TreeMap<>(Map.of(
                "type", "about:blank", "title", getMessage(), "status", status, "code", code, "detail", getMessage()));

        return Answer.json(status, body).with("Content-Type", "application/problem+json");
    }
}
