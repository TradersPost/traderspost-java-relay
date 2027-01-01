package io.traderspost.relay;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/** What this server answers. */
public final class Answer {
    private final int status;
    private final Map<String, String> headers;
    private final byte[] body;

    private Answer(int status, Map<String, String> headers, byte[] body) {
        this.status = status;
        this.headers = headers;
        this.body = body;
    }

    /** An answer with this body. Say with {@link #with} what it is. */
    public static Answer of(int status, byte[] body) {
        return new Answer(status, Collections.emptyMap(), body.clone());
    }

    /** An answer without a body. */
    public static Answer empty(int status) {
        return of(status, new byte[0]);
    }

    /** JSON, made by Jackson from a map, a record or another object. */
    public static Answer json(Object body) {
        return json(200, body);
    }

    /** JSON with another status than 200. */
    public static Answer json(int status, Object body) {
        return of(status, Json.bytes(body)).with("Content-Type", "application/json");
    }

    static Answer redirect(String address) {
        return empty(302).with("Location", address);
    }

    /** The same with one more header. */
    public Answer with(String header, String value) {
        var all = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
        all.putAll(headers);
        all.put(header, value);

        return new Answer(status, all, body);
    }

    int status() {
        return status;
    }

    Map<String, String> headers() {
        return headers;
    }

    byte[] body() {
        return body;
    }
}
