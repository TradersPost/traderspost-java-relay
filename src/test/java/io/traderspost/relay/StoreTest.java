package io.traderspost.relay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.stream.StreamSubscription;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** What is shared between the processes of an app, and what is left after a restart. */
final class StoreTest extends RelayTest {
    private final OpenStore store = new OpenStore();

    private Relay.Builder stored() {
        return with().store(store, App.SECRET);
    }

    @Test
    void aSignInIsStillThereAfterARestart() throws Exception {
        var token = app(stored()).signIn();
        var again = app(stored());
        assertEquals(200, again.get("/v1/account", token).statusCode());
        again.signIn();
        assertEquals(1, fake.to("/oauth/register").size());
        // With another secret nobody is signed in, and people can sign in again.
        var other = app(with().store(store, "x".repeat(32)));
        assertEquals(401, other.get("/v1/account", token).statusCode());
        assertEquals(200, other.get("/v1/account", other.signIn()).statusCode());
    }

    @Test
    void aSignInCanBeginInOneProcessAndEndInAnother() throws Exception {
        var one = app(stored());
        var two = app(stored());
        var code = App.told(two.comeBack(one.state(), "code=tp-code"), "code");
        // Of two that come together only one gets it.
        var answers = CallsTest.together(List.of(
                () -> one.take(code, App.VERIFIER).statusCode(),
                () -> two.take(code, App.VERIFIER).statusCode()));
        assertEquals(List.of(200, 400), answers.stream().sorted().toList());
    }

    @Test
    void processesShareOneRenewal() throws Exception {
        var one = app(stored());
        var two = app(stored());
        fake.lasts = 30;
        var token = one.signIn();
        fake.lasts = 3600;
        Callable<Integer> first = () -> one.get("/v1/account", token).statusCode();
        Callable<Integer> second = () -> two.get("/v1/account", token).statusCode();
        assertEquals(
                List.of(200, 200, 200, 200, 200, 200),
                CallsTest.together(List.of(first, second, first, second, first, second)));
        assertEquals(2, fake.to("/oauth/token").size());
    }

    @Test
    void signingOutInOneProcessCountsInTheOther() throws Exception {
        var one = app(stored());
        var two = app(stored(), times(30_000, 60_000, 15_000, 50));
        var token = one.signIn();
        var phone = two.phone(token, "trading");
        one.signOut(token);
        assertEquals(4403, phone.closed());
        assertEquals(401, two.get("/v1/account", token).statusCode());
    }

    @Test
    void nobodyIsSignedOutWhenTheStoreFails() throws Exception {
        var one = app(stored());
        var token = one.signIn();
        store.broken = true;
        assertEquals(200, one.get("/v1/account", token).statusCode());
        var two = app(stored());
        var answer = two.get("/v1/account", token);
        assertEquals(503, answer.statusCode());
        assertFalse(answer.body().contains("gone"), answer.body());
        store.broken = false;
        assertEquals(200, two.get("/v1/account", token).statusCode());
    }

    @Test
    void aCallIsNotSentWhenTheStoreFailsAtARenewal() throws Exception {
        var app = app(stored());
        fake.lasts = 30;
        var token = app.signIn();
        store.broken = true;
        for (var path : List.of("/v1/account", "/hello")) {
            var answer = app.get(path, token);
            assertEquals(503, answer.statusCode());
            assertTrue(answer.body().contains("\"code\":\"not_ready\""), answer.body());
        }
        assertEquals(0, fake.to("/v1/account").size());
        store.broken = false;
        assertEquals(200, app.get("/v1/account", token).statusCode());
    }

    @Test
    void theStoreNeverGetsATokenThatCanBeRead() throws Exception {
        var app = app(stored());
        var token = app.signIn();
        var ticket = app.ticket(token, "trading");
        assertEquals(200, app.get("/hello", token).statusCode());
        assertTrue(store.values.size() >= 6);
        store.values.forEach((key, value) -> {
            var all = key + new String(value, StandardCharsets.ISO_8859_1);
            for (var secret : List.of(token, ticket, "access-", "refresh-", "Test account")) {
                assertFalse(all.contains(secret), key);
            }
        });
    }

    private record Kept(String is) {}

    @Test
    void aValueOnlyOpensAtItsOwnKeyAndInItsTime() throws Exception {
        var vault = new Vault(store, App.SECRET, Times.USUAL, LoggerFactory.getLogger("test"));
        var later = Instant.now().plusSeconds(3600);
        vault.save("session/one", new Kept("mine"), later);
        assertEquals(Optional.of(new Kept("mine")), vault.load("session/one", Kept.class));
        store.put("session/two", store.values.get("session/one"), later);
        assertEquals(Optional.empty(), vault.load("session/two", Kept.class));
        // Also when the store gives it for too long.
        vault.save("session/old", new Kept("mine"), Instant.now().minusSeconds(1));
        store.put("session/old", store.values.get("session/old"), later);
        assertEquals(Optional.empty(), vault.load("session/old", Kept.class));
        // And when somebody cut it short.
        store.put("session/one", new byte[] {1, 2, 3}, later);
        assertEquals(Optional.empty(), vault.load("session/one", Kept.class));
    }

    /** The third test case of RFC 5869, which has no salt. */
    @Test
    void theKeyIsMadeAsTheStandardSays() {
        var key = Secret.key(HexFormat.of().parseHex("0b".repeat(22)), "");
        assertEquals(
                "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d",
                HexFormat.of().formatHex(key));
    }

    @Test
    void aStoreNeedsALongSecret() {
        assertThrows(
                IllegalArgumentException.class,
                () -> with().store(new MemoryStore(), "short").build());
    }

    @Test
    void aClaimHasOneHolder() {
        var memory = new MemoryStore();
        assertTrue(memory.claim("own", "one", Duration.ofMinutes(1)));
        assertFalse(memory.claim("own", "two", Duration.ofMinutes(1)));
        assertFalse(memory.claim("own", "two", Duration.ZERO));
        assertTrue(memory.claim("own", "one", Duration.ofMinutes(1)));
        assertTrue(memory.claim("own", "one", Duration.ZERO));
        assertTrue(memory.claim("own", "two", Duration.ofMinutes(1)));
    }

    @Test
    void aServerThatIsAlwaysOnGoesOnAfterARestart() throws Exception {
        var quick = times(30_000, 30_000, 20, 50);
        var with = withOwnCode().store(store, App.SECRET).alwaysOn(true);
        var one = app(with, quick);
        one.signIn();
        fake.socket("trading", 1);
        // The second process waits while the first one runs the code, and takes over when that one ends.
        app(with, quick);
        Thread.sleep(150);
        assertEquals(1, fake.connections("trading"));
        one.close();
        app(with, quick);
        var trading = fake.socket("trading", 2);
        trading.say(order("order", "", trading.subscribed()));
        Until.it("an order", () -> heard.equals(List.of("order")));
        Thread.sleep(150);
        assertEquals(2, fake.connections("trading"));
        assertEquals(1, fake.to("/v1/account").size());
    }

    private App slowToStop(String name, CountDownLatch goOn) {
        return app(
                stored().alwaysOn(true)
                        .start(who -> {
                            heard.add(name);
                            who.subscribe(StreamSubscription.orders());
                            while (name.equals("one") && goOn.getCount() > 0) {
                                Thread.onSpinWait(); // it does not listen to the interrupt
                            }
                        })
                        .happened((who, event) -> {}),
                times(30_000, 100, 20, 50));
    }

    @Test
    void anotherProcessWaitsForCodeThatIsSlowToStop() throws Exception {
        var goOn = new CountDownLatch(1);
        var one = slowToStop("one", goOn);
        one.signIn();
        Until.it("the code starts", () -> heard.equals(List.of("one")));
        slowToStop("two", goOn);
        var stopping = Thread.ofVirtual().start(one::close);
        Thread.sleep(400);
        assertEquals(List.of("one"), heard);
        goOn.countDown();
        stopping.join();
        Until.it("the other process goes on", () -> heard.equals(List.of("one", "two")));
    }

    @Test
    void aClientCanUseAnyProcess() throws Exception {
        var one = app(stored());
        var two = app(stored());
        var phone = two.dial(one.ticket(one.signIn(), "market"), "market");
        assertEquals("hello", Json.text(phone.next(), "type"));
        phone.subscribe("quotes", ", \"symbols\": [\"AAPL\"]");
        assertEquals(1, fake.connections("market"));
    }
}
