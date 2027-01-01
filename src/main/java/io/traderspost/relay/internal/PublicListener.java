package io.traderspost.relay.internal;

import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;

/** Not for you. Jetty only takes a listener that is public, so this one stands before one that is not. */
public final class PublicListener implements Session.Listener {
    private final Session.Listener inner;

    /** Passes on what this hears: that it opened and closed, texts and errors. */
    public PublicListener(Session.Listener inner) {
        this.inner = inner;
    }

    @Override
    public void onWebSocketOpen(Session session) {
        inner.onWebSocketOpen(session);
    }

    @Override
    public void onWebSocketText(String message) {
        inner.onWebSocketText(message);
    }

    @Override
    public void onWebSocketError(Throwable error) {
        inner.onWebSocketError(error);
    }

    @Override
    public void onWebSocketClose(int code, String reason, Callback done) {
        inner.onWebSocketClose(code, reason, done);
    }
}
