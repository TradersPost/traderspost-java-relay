package io.traderspost.relay;

import java.nio.charset.StandardCharsets;

/** A call of the client that changes something. */
public final class Change {
    private final Person who;
    private final String method;
    private final String path;
    private byte[] body;
    private int status;
    private String answer = "";

    Change(Person who, String method, String path, byte[] body) {
        this.who = who;
        this.method = method;
        this.path = path;
        this.body = body;
    }

    /** Who makes the call. */
    public Person who() {
        return who;
    }

    /** Such as {@code POST}. */
    public String method() {
        return method;
    }

    /** The path as it came: it is not decoded. */
    public String path() {
        return path;
    }

    /** What is sent. */
    public String body() {
        return new String(body, StandardCharsets.UTF_8);
    }

    /** Sends something else. It is for {@link Relay.Builder#before}. */
    public void body(String body) {
        this.body = body.getBytes(StandardCharsets.UTF_8);
    }

    byte[] bytes() {
        return body;
    }

    /** What TradersPost answered, for {@link Relay.Builder#after}. */
    public int status() {
        return status;
    }

    /** The body of the answer, for {@link Relay.Builder#after}. */
    public String answer() {
        return answer;
    }

    void answered(int status, byte[] answer) {
        this.status = status;
        this.answer = new String(answer, StandardCharsets.UTF_8);
    }
}
