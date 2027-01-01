package io.traderspost.relay;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session.Listener;

/**
 * Answers as TradersPost does, on a port of this computer. Each sign-in and each renewal gives new tokens, and a refresh token works once. It writes
 * down what it was asked, and does what the test says.
 */
final class FakeTradersPost implements AutoCloseable {
    static final String ACCOUNT =
            "{\"id\": \"00000000-0000-4000-b000-000000000001\", \"name\": \"Test account\", \"status\": \"paid\","
                    + " \"timezone\": \"America/New_York\", \"is_active\": true}";

    record Asked(String method, String path, String target, String token, String key, String body) {}

    final Web web;
    final List<Asked> calls = new CopyOnWriteArrayList<>();
    final Set<String> refreshTokens = ConcurrentHashMap.newKeySet();
    /** Tokens that open no live data any more. */
    final Set<String> refused = ConcurrentHashMap.newKeySet();

    volatile int lasts = 3600;
    /** It hangs up, is too busy to renew, or refuses every token. */
    volatile boolean silent;

    volatile boolean busy;
    volatile boolean closed;
    /** It takes a renewal, and the answer is lost. */
    volatile boolean lost;

    /** The answer to the call that opens the live data, when it is another one. */
    volatile String odd = "";

    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private int count;

    FakeTradersPost() throws Exception {
        web = new Web(this::answer, this::connect);
    }

    @Override
    public void close() {
        web.close();
    }

    private synchronized Answer answer(Request request) {
        var path = request.path();
        var token = token(request);
        var body = new String(request.body(), java.nio.charset.StandardCharsets.UTF_8);
        var target = path + (request.query().isEmpty() ? "" : "?" + request.query());
        calls.add(new Asked(
                request.method(),
                path,
                target,
                token,
                request.header("Idempotency-Key").orElse(""),
                body));
        var refresh = path.startsWith("/oauth/") ? request.form().apply("refresh_token") : "";
        var renewal = path.equals("/oauth/token") && body.contains("grant_type=refresh_token");
        if (silent && (renewal || path.startsWith("/v1/"))) {
            return null;
        }
        if (renewal && busy) {
            return json(429, "{\"error\": \"temporarily_unavailable\"}");
        }
        if (renewal && !refreshTokens.contains(refresh)) {
            return json(400, "{\"error\": \"invalid_grant\"}");
        }
        if (closed && path.startsWith("/v1/")) {
            return json(401, "{\"status\": 401, \"code\": \"unauthorized\", \"detail\": \"Over.\"}")
                    .with("Content-Type", "application/problem+json");
        }

        return switch (path) {
            case "/.well-known/oauth-authorization-server" ->
                Answer.json(Map.of(
                        "issuer", web.address,
                        "authorization_endpoint", web.address + "/oauth/authorize",
                        "token_endpoint", web.address + "/oauth/token",
                        "registration_endpoint", web.address + "/oauth/register",
                        "revocation_endpoint", web.address + "/oauth/revoke"));
            case "/oauth/register" -> json(201, "{\"client_id\": \"tp-app\"}");
            case "/oauth/revoke" -> json(200, "");
            case "/oauth/token" -> tokens(refresh);
            case "/v1/account" -> json(200, ACCOUNT);
            case "/v1/streaming/sessions" ->
                refused.contains(token)
                        ? json(401, "{\"status\": 401, \"code\": \"invalid_token\", \"detail\": \"Over.\"}")
                        : session(token);
            default ->
                path.endsWith("/orders")
                        ? json(201, "{\"order\": {\"id\": \"o1\"}}")
                        : Answer.json(Map.of("asked", target));
        };
    }

    private Answer tokens(String refresh) {
        refreshTokens.remove(refresh);
        count++;
        refreshTokens.add("refresh-" + count);

        return lost
                ? null
                : Answer.json(Map.of(
                        "access_token",
                        "access-" + count,
                        "refresh_token",
                        "refresh-" + count,
                        "token_type",
                        "Bearer",
                        "expires_in",
                        lasts,
                        "scope",
                        "read:account"));
    }

    private Answer session(String token) {
        if (!odd.isEmpty()) {
            return json(201, odd);
        }

        return json(201, """
                {"subprotocol": "traderspost.v1", "endpoints": {"market": %s, "trading": %s}, "accounts": [], "extra": {},
                 "limits": {"max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384}}
                """.formatted(at("market", token), at("trading", token)));
    }

    private String at(String name, String token) {
        return "{\"url\": \"%s/socket/%s\", \"ticket\": \"%s\", \"expires_at\": \"2099-01-01T00:00:00Z\"}"
                .formatted(web.address.replace("http:", "ws:"), name, token);
    }

    private static Answer json(int status, String body) {
        return Answer.of(status, body.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .with("Content-Type", "application/json");
    }

    private static String token(Request request) {
        return request.header("Authorization").orElse("").replace("Bearer ", "");
    }

    List<Asked> to(String path) {
        return calls.stream().filter(one -> one.path.equals(path)).toList();
    }

    // --- Live data ---

    private Listener connect(Request request) {
        var one = new Socket(request.path().substring("/socket/".length()), token(request));
        sockets.add(one);

        return one;
    }

    private List<Socket> of(String endpoint) {
        return sockets.stream().filter(one -> one.endpoint.equals(endpoint)).toList();
    }

    int connections(String endpoint) {
        return of(endpoint).size();
    }

    /** The connection to an endpoint that came as number {@code n}, from 1. */
    Socket socket(String endpoint, int n) throws Exception {
        Until.it("connection " + n + " to " + endpoint, () -> connections(endpoint) >= n);

        return of(endpoint).get(n - 1);
    }

    /** TradersPost's end of a live connection. */
    static final class Socket implements Listener {
        final String endpoint;
        final String token;
        /** The channel that it refuses. */
        volatile String refuses = "";

        private volatile org.eclipse.jetty.websocket.api.Session session;
        private final LinkedBlockingQueue<JsonNode> asked = new LinkedBlockingQueue<>();
        private final CountDownLatch over = new CountDownLatch(1);
        private int given;

        Socket(String endpoint, String token) {
            this.endpoint = endpoint;
            this.token = token;
        }

        @Override
        public void onWebSocketOpen(org.eclipse.jetty.websocket.api.Session opened) {
            session = opened;
            say("""
                    {"type": "hello", "protocol": "traderspost.stream.v1", "session_id": "theirs",
                     "expires_at": "2099-01-01T00:00:00Z", "accounts": [], "sources": []}""");
            opened.demand();
        }

        @Override
        public void onWebSocketText(String text) {
            var command = Json.object(text).orElseThrow();
            if (Json.text(command, "op").equals("subscribe")) {
                var id = Json.text(command, "id");
                if (command.path("channels").path(0).asText().equals(refuses)) {
                    say("{\"type\": \"error\", \"id\": \"" + id
                            + "\", \"code\": \"not_found\", \"message\": \"No such thing.\"}");
                } else {
                    given++;
                    command.put("given", "theirs-" + given);
                    say("{\"type\": \"subscribed\", \"id\": \"" + id + "\", \"subscription_id\": \"theirs-" + given
                            + "\", \"channels\": " + command.get("channels") + ", \"accounts\": [], \"sources\": []}");
                }
            }
            asked.add(command);
            session.demand();
        }

        @Override
        public void onWebSocketClose(int code, String reason, Callback done) {
            over.countDown();
            done.succeed();
        }

        void say(String text) {
            session.sendText(text, Callback.NOOP);
        }

        /** The next command of this kind that the server sent. */
        JsonNode next(String op) throws InterruptedException {
            while (true) {
                var one = asked.poll(5, TimeUnit.SECONDS);
                if (one == null) {
                    throw new AssertionError("The server did not send " + op);
                }
                if (Json.text(one, "op").equals(op)) {
                    return one;
                }
            }
        }

        /** The id of the next subscription. */
        String subscribed() throws InterruptedException {
            return Json.text(next("subscribe"), "given");
        }

        void close() {
            session.close(1011, "", Callback.NOOP);
        }

        /** Waits until the server has closed it. */
        void waitForEnd() throws InterruptedException {
            if (!over.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("The " + endpoint + " connection to TradersPost is still open");
            }
        }
    }
}
