package io.traderspost.relay;

/** The store did not answer. */
final class StoreFailed extends RuntimeException {
    private static final long serialVersionUID = 1L;

    StoreFailed(Throwable cause) {
        super("The store did not answer: " + cause, cause);
    }
}
