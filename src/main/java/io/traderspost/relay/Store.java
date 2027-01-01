package io.traderspost.relay;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Keeps what this server must still know after it slept or started again, and shares it with the other processes of the app. Make one for the
 * database that you have. The values are encrypted before they come here, so it only has to keep bytes.
 *
 * <p>It is called from many virtual threads at the same time. It can wait for its database, and throw what the database throws. One that takes
 * longer than 10 seconds is interrupted.
 */
public interface Store {
    /** The value of a key, or nothing when there is none or its time is over. */
    Optional<byte[]> get(String key) throws Exception;

    /** Keeps a value until {@code ends}, in place of the one before. */
    void put(String key, byte[] value, Instant ends) throws Exception;

    /**
     * Takes a value away, and says whether there was one. Of two calls at the same time only one may hear that there was, and one whose time is
     * over does not count.
     */
    boolean delete(String key) throws Exception;

    /** The keys that begin with {@code prefix}. Only a server that is always on asks. */
    List<String> keys(String prefix) throws Exception;

    /**
     * Gives a key to {@code holder} for as long as {@code lasts} says, and says whether it did. It does not when another holder has the key and
     * their time is not over. The one who has it may claim it again, for longer, and gives it back with a {@code lasts} of 0. It must do this in
     * one step, as an SQL {@code INSERT ... ON CONFLICT ... DO UPDATE ... WHERE} does. Claims and values are apart: a key can have both.
     */
    boolean claim(String key, String holder, Duration lasts) throws Exception;
}
