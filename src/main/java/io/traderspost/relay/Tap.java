package io.traderspost.relay;

import io.traderspost.stream.WebSocketConnector;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Sits between the SDK and the connection to TradersPost. The SDK keeps the connection: sessions, tickets, pings, renewals, and how fast commands may
 * come. Here the devices get the frames as they came, and their subscriptions go out as they asked for them.
 */
record Tap(WebSocketConnector inner, Line line) implements WebSocketConnector {
    @Override
    public Connection connect(URI url, String subprotocol, String ticket, Handler handler, Duration timeout)
            throws IOException, InterruptedException {
        return new Sending(inner.connect(url, subprotocol, ticket, new Hearing(handler, line), timeout), line);
    }

    private record Hearing(Handler inner, Line line) implements Handler {
        @Override
        public void onText(String text) {
            try {
                line.heard(text);
            } finally {
                inner.onText(text);
            }
        }

        @Override
        public void onClose(int code, String reason) {
            inner.onClose(code, reason);
        }

        @Override
        public void onError(Throwable error) {
            inner.onError(error);
        }
    }

    private record Sending(Connection inner, Line line) implements Connection {
        @Override
        public String getSubprotocol() {
            return inner.getSubprotocol();
        }

        @Override
        public CompletableFuture<Void> sendText(String text) {
            Optional<String> command = line.command(text);

            return command.isPresent() ? inner.sendText(command.get()) : CompletableFuture.completedFuture(null);
        }

        @Override
        public void request() {
            inner.request();
        }

        @Override
        public void sendClose(int code, String reason) {
            inner.sendClose(code, reason);
        }

        @Override
        public void abort() {
            inner.abort();
        }
    }
}
