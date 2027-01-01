package io.traderspost.relay;

import java.util.concurrent.Callable;

/** Waits for something that happens in another thread. */
final class Until {
    private Until() {}

    static void it(String what, Callable<Boolean> is) throws Exception {
        for (var tries = 0; tries < 1000; tries++) {
            if (is.call()) {
                return;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("It did not happen: " + what);
    }
}
