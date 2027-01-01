package io.traderspost.relay;

import java.util.regex.Pattern;

/**
 * A call that the client may make.
 *
 * @param method such as {@code GET}
 * @param path what the whole path must match. The path is not decoded.
 */
public record Allow(String method, Pattern path) {
    /** The same with a regular expression as text. */
    public Allow(String method, String path) {
        this(method, Pattern.compile(path));
    }

    /** Whether it allows this call. */
    public boolean matches(String method, String path) {
        return this.method.equals(method) && this.path.matcher(path).matches();
    }
}
