package io.traderspost.relay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

final class SignInTest extends RelayTest {
    @Test
    void theClientGetsATokenOfThisServerAndNeverOneOfTradersPost() throws Exception {
        var app = app();
        var back = app.comeBack(app.state(), "code=tp-code");
        assertTrue(back.headers().firstValue("Location").orElseThrow().startsWith(App.CLIENT + "?"));
        assertEquals("mine", App.told(back, "state"));
        assertEquals("http://server.test", App.told(back, "iss"));
        var taken = app.take(App.told(back, "code"), App.VERIFIER).body();
        assertFalse(taken.contains("access-1") || taken.contains("refresh"), taken);

        var token = app.signIn();
        assertEquals(FakeTradersPost.ACCOUNT, app.get("/v1/account", token).body());
        assertEquals("{\"hello\":\"Test account\"}", app.get("/hello", token).body());
        // Once more to learn who it is.
        assertEquals(
                List.of("access-2", "access-2", "access-2"),
                fake.to("/v1/account").stream()
                        .map(FakeTradersPost.Asked::token)
                        .toList());
    }

    @Test
    void aSignInOnlyGoesBackToTheClient() throws Exception {
        var app = app();
        for (var address : List.of(
                "https://evil.test/",
                "com.example.app://other",
                "http://localhost.evil.test/",
                "http://localhost/x",
                "")) {
            assertEquals(400, app.ask(address, "read:account").statusCode(), address);
        }
        assertEquals(302, app.ask("http://localhost:8081", "read:account").statusCode());
    }

    @Test
    void itNeverAsksForRealMoney() throws Exception {
        var asked = app().ask(App.CLIENT, "read:account write:trading:live write:trading:paper");
        assertEquals("read:account write:trading:paper", App.told(asked, "scope"));
    }

    @Test
    void aCodeWorksOnceAndOnlyForWhoAsked() throws Exception {
        var app = app();
        assertEquals(
                "{\"error\":\"invalid_grant\"}",
                app.take(app.code(), "w".repeat(43)).body());
        var code = app.code();
        assertEquals(200, app.take(code, App.VERIFIER).statusCode());
        assertEquals(400, app.take(code, App.VERIFIER).statusCode());
    }

    @Test
    void thePersonCanSayNo() throws Exception {
        var app = app();
        assertEquals("access_denied", App.told(app.comeBack(app.state(), "error=access_denied"), "error"));
        assertEquals(400, app.get("/oauth/back?state=invented&code=x", "").statusCode());
    }

    @Test
    void signingOutEndsItAtTradersPostToo() throws Exception {
        var app = app();
        var token = app.signIn();
        assertEquals(200, app.signOut(token));
        assertTrue(fake.to("/oauth/revoke").getFirst().body().contains("refresh-1"));
        assertEquals(401, app.get("/v1/account", token).statusCode());
    }

    @Test
    void itRegistersAgainBeforeTradersPostForgetsIt() throws Exception {
        var store = new LongStore();
        var app = app(with().store(store, App.SECRET));
        app.signIn();
        fake.lasts = (int) Duration.ofDays(40).toSeconds();
        var token = app.signIn();
        assertEquals(1, fake.to("/oauth/register").size());
        clock.by = Times.REGISTERED.plusSeconds(1);
        app.signIn();
        app.signIn();
        assertEquals(2, fake.to("/oauth/register").size());
        assertEquals(200, app.get("/v1/account", token).statusCode());
        clock.by = Times.SESSION.plusSeconds(1);
        assertEquals(401, app.get("/v1/account", token).statusCode());
    }

    /** Keeps what is saved for longer than it should, as the clock of the relay is ahead of this one. */
    private static final class LongStore implements Store {
        private final MemoryStore inner = new MemoryStore();

        @Override
        public java.util.Optional<byte[]> get(String key) {
            return inner.get(key);
        }

        @Override
        public void put(String key, byte[] value, java.time.Instant ends) {
            inner.put(key, value, ends.plus(Duration.ofDays(99)));
        }

        @Override
        public boolean delete(String key) {
            return inner.delete(key);
        }

        @Override
        public List<String> keys(String prefix) {
            return inner.keys(prefix);
        }

        @Override
        public boolean claim(String key, String holder, Duration lasts) {
            return inner.claim(key, holder, lasts);
        }
    }

    @Test
    void aPageOfTheClientMayAsk() throws Exception {
        var app = app();
        for (var path : List.of("/.well-known/oauth-authorization-server", "/v1/account", "/nothing")) {
            var answer = app.get(path, "");
            assertEquals(
                    "*",
                    answer.headers().firstValue("Access-Control-Allow-Origin").orElse(""),
                    path);
        }
        var client = java.net.http.HttpClient.newHttpClient();
        var before = client.send(
                app.request("/v1/account", "")
                        .method("OPTIONS", java.net.http.HttpRequest.BodyPublishers.noBody())
                        .header("Access-Control-Request-Method", "GET")
                        .header("Access-Control-Request-Headers", "authorization")
                        .build(),
                java.net.http.HttpResponse.BodyHandlers.ofString());
        assertEquals(204, before.statusCode());
        assertEquals(
                "authorization",
                before.headers().firstValue("Access-Control-Allow-Headers").orElse(""));
    }
}
