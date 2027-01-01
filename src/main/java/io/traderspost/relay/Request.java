package io.traderspost.relay;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** A call of the client. */
public final class Request {
    /** The largest body that is taken. */
    static final int LARGEST = 1 << 20;

    private final String method;
    private final String path;
    private final String query;
    private final Function<String, String> headers;
    private final Supplier<byte[]> body;
    private final Map<String, String> parts;

    Request(String method, String path, String query, Function<String, String> headers, Supplier<byte[]> body) {
        this(method, path, query, headers, body, Map.of());
    }

    private Request(
            String method,
            String path,
            String query,
            Function<String, String> headers,
            Supplier<byte[]> body,
            Map<String, String> parts) {
        this.method = method;
        this.path = path;
        this.query = query == null ? "" : query;
        this.headers = headers;
        this.body = body;
        this.parts = parts;
    }

    Request with(Map<String, String> parts) {
        return new Request(method, path, query, headers, body, parts);
    }

    /** Such as {@code GET}. */
    public String method() {
        return method;
    }

    /** The path as it came: it is not decoded, and no dots are resolved. */
    public String path() {
        return path;
    }

    /** In a call that was added as {@code GET /notes/{id}} this is the {@code id}, decoded. */
    public String part(String name) {
        return Optional.ofNullable(parts.get(name))
                .orElseThrow(() -> new IllegalArgumentException("The path has no {" + name + "}."));
    }

    /** What the address has after the question mark, as it came. */
    public String query() {
        return query;
    }

    /** A value of the query, decoded. */
    public Optional<String> query(String name) {
        return Optional.ofNullable(values(query).get(name));
    }

    /** A header. */
    public Optional<String> header(String name) {
        return Optional.ofNullable(headers.apply(name));
    }

    /** The body. It is read at the first call, and is refused when it is larger than 1 MiB. */
    public byte[] body() {
        return body.get();
    }

    /** The values of a form, or nothing for those it does not have. */
    Function<String, String> form() {
        var values = values(new String(body(), StandardCharsets.UTF_8));

        return name -> values.getOrDefault(name, "");
    }

    /** The first value of each name. */
    private static Map<String, String> values(String encoded) {
        var values = new HashMap<String, String>();
        try {
            for (var one : encoded.split("&", -1)) {
                var at = one.indexOf('=');
                var name = at < 0 ? one : one.substring(0, at);
                values.putIfAbsent(decoded(name), at < 0 ? "" : decoded(one.substring(at + 1)));
            }
        } catch (IllegalArgumentException unreadable) {
            throw new Refused(400, "invalid_request", "This cannot be read.");
        }

        return values;
    }

    private static String decoded(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }
}
