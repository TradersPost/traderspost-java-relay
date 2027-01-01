package io.traderspost.relay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class CallsTest extends RelayTest {
    static List<Integer> together(List<Callable<Integer>> calls) throws Exception {
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var answers = new ArrayList<Integer>();
            for (var one : threads.invokeAll(calls)) {
                answers.add(one.get());
            }

            return answers;
        }
    }

    @Test
    void onlyAllowedCallsArePassedOn() throws Exception {
        var app = app();
        assertEquals(401, app.get("/v1/account", "").statusCode());
        assertEquals(401, app.get("/hello", "invented").statusCode());
        var token = app.signIn();
        var path = "/v1/connection-accounts/abc/positions/BTC%2FUSD?cursor=a%2Fb&limit=5";
        assertEquals("{\"asked\":\"" + path + "\"}", app.get(path, token).body());
        var before = fake.calls.size();
        for (var call : List.of(
                "POST /v1/connection-accounts/abc/orders",
                "DELETE /v1/strategies/abc",
                "GET /v1/%2e%2e/oauth/token",
                "GET /v1/a%2E%2E",
                "GET /v1//evil",
                "GET /v1/../oauth/token",
                "GET /v1/a/../account",
                "GET /v1/a;b=c")) {
            var parts = call.split(" ", 2);
            assertEquals(403, app.call(parts[0], parts[1], token, "").statusCode(), call);
        }
        assertEquals(404, app.get("/oauth/../v1/account", token).statusCode());
        assertEquals(before, fake.calls.size());
    }

    /** A pattern such as {@code [^/]+} takes two dots too. */
    @Test
    void aPathThatLeadsSomewhereElseIsRefusedWhateverIsAllowed() throws Exception {
        var app = app(
                with().allow(new Allow("GET", "/v1/.*"), new Allow("POST", "/v1/connection-accounts/[^/]+/orders")));
        var token = app.signIn();
        var before = fake.calls.size();
        for (var part : List.of(
                "..", ".", "%2e%2e", "%2E.", ".%2e", "..%2f..", "a%2F..", "..%5Cb", "a%5c.", "a%2f..%2Fb", "%2e")) {
            var path = "/v1/connection-accounts/" + part + "/orders";
            assertEquals(403, app.call("POST", path, token, "{}").statusCode(), path);
        }
        for (var path : List.of("/v1/..", "/v1/a/.", "/v1/../oauth/token")) {
            assertEquals(403, app.get(path, token).statusCode(), path);
        }
        assertEquals(before, fake.calls.size());
        for (var path : List.of("/v1/BTC%2FUSD", "/v1/BRK.B", "/v1/a..b", "/v1/.a", "/v1/a%2F.b")) {
            assertEquals(200, app.get(path, token).statusCode(), path);
        }
    }

    @Test
    void aCallOfYourOwnCanHaveAPartThatChanges() throws Exception {
        var app = app();
        var token = app.signIn();
        assertEquals("{\"id\":\"a/b+c\"}", app.get("/notes/a%2Fb+c", token).body());
        assertEquals(404, app.get("/notes/a/b", token).statusCode());
    }

    @Test
    void aCallIsSentOnceEvenWithoutAnAnswer() throws Exception {
        var app = app(with().allow(new Allow("POST", "/v1/orders")));
        var token = app.signIn();
        fake.silent = true;
        var answer = app.call("POST", "/v1/orders", token, "{\"symbol\": \"AAPL\"}");
        assertEquals(504, answer.statusCode());
        assertTrue(answer.body().contains("\"code\":\"no_answer\""), answer.body());
        var calls = fake.to("/v1/orders");
        assertEquals(1, calls.size());
        assertEquals("one", calls.getFirst().key());
        assertEquals("{\"symbol\": \"AAPL\"}", calls.getFirst().body());
    }

    /** By itself the HTTP client of Java sends a GET again when the connection was used before. */
    @Test
    void theHttpClientNeverSendsACallAgain() throws Exception {
        var count = new AtomicInteger();
        try (var web = new Web(
                request -> {
                    if (request.path().equals("/first")) {
                        return Answer.empty(200);
                    }
                    count.incrementAndGet();

                    return null;
                },
                request -> null)) {
            for (var method : List.of("GET", "POST", "PUT", "DELETE")) {
                count.set(0);
                var api = new Api(web.address, null);
                assertEquals(
                        200, api.send("GET", "/first", Map.of(), new byte[0]).statusCode());
                var no = assertThrows(
                        Refused.class,
                        () -> api.send(method, "/", Map.of("Idempotency-Key", "one"), new byte[0]),
                        method);
                assertEquals(504, no.status());
                assertEquals(1, count.get(), method);
            }
        }
    }

    @Test
    void callsThatComeTogetherShareOneRenewal() throws Exception {
        var app = app();
        fake.lasts = 30;
        var token = app.signIn();
        fake.lasts = 3600;
        Callable<Integer> call = () -> app.get("/v1/account", token).statusCode();
        assertEquals(List.of(200, 200, 200, 200, 200), together(List.of(call, call, call, call, call)));
        assertEquals(2, fake.to("/oauth/token").size());
        assertTrue(fake.to("/v1/account").stream().allMatch(one -> one.token().equals("access-2")));
    }

    @Test
    void aRenewalGoesOnWhenTheCallerGivesUp() throws Exception {
        var app = app();
        fake.lasts = 30;
        var token = app.signIn();
        fake.lasts = 3600;
        try (var socket = new Socket(
                InetAddress.getLoopbackAddress(), URI.create(app.address).getPort())) {
            var call = "GET /v1/account HTTP/1.1\r\nHost: here\r\nAuthorization: Bearer " + token + "\r\n\r\n";
            socket.getOutputStream().write(call.getBytes(StandardCharsets.UTF_8));
        }
        assertEquals(200, app.get("/v1/account", token).statusCode());
        assertEquals(2, fake.to("/oauth/token").size());
    }

    @Test
    void nobodyIsSignedOutWhileTradersPostIsDown() throws Exception {
        var app = app();
        fake.lasts = 30;
        var token = app.signIn();
        fake.silent = true;
        assertEquals(503, app.get("/v1/account", token).statusCode());
        assertEquals(503, app.get("/hello", token).statusCode());
        assertEquals(0, fake.to("/v1/account").size());
        fake.silent = false;
        assertEquals(200, app.get("/v1/account", token).statusCode());
    }

    @Test
    void aSignInEndsWhenTheNewTokensWereLost() throws Exception {
        var app = app();
        fake.lasts = 30;
        var token = app.signIn();
        fake.lost = true;
        assertEquals(503, app.get("/v1/account", token).statusCode());
        fake.lost = false;
        assertEquals(401, app.get("/v1/account", token).statusCode());
        assertEquals(401, app.get("/hello", token).statusCode());
        assertEquals(3, fake.to("/oauth/token").size());
    }

    @Test
    void aCallCanBeTooLarge() throws Exception {
        var app = app(with().allow(new Allow("POST", "/v1/orders")));
        var token = app.signIn();
        assertEquals(
                201, app.call("POST", "/v1/orders", token, "x".repeat(1 << 20)).statusCode());
        assertEquals(
                413,
                app.call("POST", "/v1/orders", token, "x".repeat((1 << 20) + 1)).statusCode());
        assertEquals(1, fake.to("/v1/orders").size());
    }

    @Test
    void aRefusedRenewalIsA401() throws Exception {
        for (var path : List.of("/hello", "/v1/account")) {
            var app = app();
            fake.lasts = 30;
            var token = app.signIn();
            fake.refreshTokens.clear();
            assertEquals(401, app.get(path, token).statusCode());
            assertEquals(0, fake.to("/v1/account").size());
        }
    }

    @Test
    void aRefreshTokenThatWasNotSpentIsKept() throws Exception {
        var app = app();
        fake.lasts = 30;
        var token = app.signIn();
        fake.busy = true;
        assertEquals(503, app.get("/v1/account", token).statusCode());
        fake.busy = false;
        assertEquals(200, app.get("/v1/account", token).statusCode());
    }

    @Test
    void whatTradersPostRefusesIsRefusedHereToo() throws Exception {
        var app = app();
        var token = app.signIn();
        fake.closed = true;
        for (var path : List.of("/hello", "/v1/account")) {
            var answer = app.get(path, token);
            assertEquals(401, answer.statusCode());
            assertEquals(
                    "application/problem+json",
                    answer.headers().firstValue("Content-Type").orElse(""));
        }
    }

    @Test
    void yourOwnCodeCanChangeOrRefuseAnOrder() throws Exception {
        var after = new CopyOnWriteArrayList<String>();
        var app = app(with().allow(new Allow("POST", "/v1/connection-accounts/[^/]+/orders"))
                .before(change -> {
                    if (change.body().contains("GME")) {
                        throw new Refused(403, "not_this_one", "This app does not trade it.");
                    }
                    change.body(change.body().replace("100", "10"));
                })
                .after(change -> {
                    after.add(change.who().name() + " " + change.status() + " " + change.answer());
                    throw new IllegalStateException("your code is wrong");
                }));
        var token = app.signIn();
        var path = "/v1/connection-accounts/a/orders";
        var refused = app.call("POST", path, token, "{\"symbol\": \"GME\"}");
        assertEquals(403, refused.statusCode());
        assertTrue(refused.body().contains("\"code\":\"not_this_one\""), refused.body());
        assertEquals(
                201,
                app.call("POST", path, token, "{\"symbol\": \"AAPL\", \"quantity\": \"100\"}")
                        .statusCode());
        assertEquals(1, fake.to(path).size());
        assertEquals(
                "{\"symbol\": \"AAPL\", \"quantity\": \"10\"}",
                fake.to(path).getFirst().body());
        assertEquals(List.of("Test account 201 {\"order\": {\"id\": \"o1\"}}"), after);
    }
}
