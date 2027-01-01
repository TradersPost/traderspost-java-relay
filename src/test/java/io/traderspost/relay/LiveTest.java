package io.traderspost.relay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.traderspost.stream.StreamSubscription;
import java.net.http.WebSocketHandshakeException;
import java.util.List;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

final class LiveTest extends RelayTest {
    private static final String AAPL = ", \"symbols\": [\"AAPL\"]";
    private static final String MSFT = ", \"symbols\": [\"MSFT\"]";

    /** Some members of a message, with a space between them. */
    private static String of(JsonNode message, String... names) {
        return String.join(
                " ",
                java.util.Arrays.stream(names)
                        .map(name -> message.path(name).isTextual()
                                ? message.path(name).textValue()
                                : message.path(name).toString())
                        .toList());
    }

    private static String quote(String symbol, String... subscriptions) {
        return "{\"type\":\"quote\",\"subscriptions\":[\"" + String.join("\",\"", subscriptions) + "\"],\"symbol\":\""
                + symbol + "\",\"ts\":\"2026-01-01T00:00:00Z\"}";
    }

    private static String command(String op, String id, String subscription) {
        return "{\"op\": \"" + op + "\", \"id\": \"" + id + "\", \"subscription_id\": \"" + subscription + "\"}";
    }

    @Test
    void devicesShareOneConnectionAndEachGetsOnlyItsOwn() throws Exception {
        var app = app();
        var token = app.signIn();
        var one = app.phone(token, "market");
        var two = app.phone(token, "market");
        var theirs = fake.socket("market", 1);
        var mine = one.subscribe("quotes", AAPL + ", \"unheard\": {\"of\": 1.0}");
        var asked = theirs.next("subscribe");
        assertEquals("[\"AAPL\"] {\"of\":1.0}", of(asked, "symbols", "unheard"));
        var other = two.subscribe("quotes", MSFT);
        var second = theirs.subscribed();
        var first = Json.text(asked, "given");
        theirs.say(quote("MSFT", second));
        theirs.say(quote("AAPL", first, second));
        assertEquals(quote("AAPL", mine), one.text());
        assertEquals(quote("MSFT", other), two.text());
        assertEquals(quote("AAPL", other), two.text());
        assertEquals(1, fake.connections("market"));
        // What nobody asks for any more ends at TradersPost too.
        two.ask(command("unsubscribe", "u", other));
        assertEquals("unsubscribed u " + other, of(two.next(), "type", "id", "subscription_id"));
        assertEquals(second, of(theirs.next("unsubscribe"), "subscription_id"));
        one.close();
        assertEquals(first, of(theirs.next("unsubscribe"), "subscription_id"));
    }

    @Test
    void whatThisServerDoesNotKnowGoesOnAsItCame() throws Exception {
        var app = app();
        var phone = app.phone(app.signIn(), "market");
        var mine = phone.subscribe("quotes", AAPL);
        var theirs = fake.socket("market", 1);
        var message =
                "{\"type\":\"new.thing\",\"subscriptions\":[\"%s\"],\"price\":101.10,\"tiny\":0.00000000012345678901234567890,"
                        + "\"large\":123456789012345678901234567890,\"more\":{},\"none\":[],\"empty\":null,\"text\":\"é/x\"}";
        theirs.say(message.formatted(theirs.subscribed()));
        assertEquals(message.formatted(mine), phone.text());
    }

    @Test
    void numbersHaveNoGapsForADevice() throws Exception {
        var app = app();
        var token = app.signIn();
        var one = app.phone(token, "trading");
        var theirs = fake.socket("trading", 1);
        one.subscribe("orders", "");
        var first = theirs.subscribed();
        var two = app.phone(token, "trading");
        two.subscribe("orders", "");
        var second = theirs.subscribed();

        theirs.say(order("snapshot", ", \"part\": 1", first));
        theirs.say(order("snapshot", ", \"part\": 2", first));
        theirs.say(order("snapshot", ", \"part\": 1", second));
        theirs.say(order("order", "", first, second));

        for (var seq : List.of("1", "1", "2")) {
            assertEquals(seq, of(one.next(), "seq"));
        }
        for (var seq : List.of("1", "2")) {
            assertEquals(seq, of(two.next(), "seq"));
        }
    }

    @Test
    void aResyncBringsASnapshotToThatDeviceAlone() throws Exception {
        var app = app();
        var one = app.phone(app.signIn(), "trading");
        var theirs = fake.socket("trading", 1);
        var mine = one.subscribe("orders", "");
        var first = theirs.subscribed();
        one.ask(command("resync", "r", mine));
        assertEquals(first, of(theirs.next("unsubscribe"), "subscription_id"));
        var again = theirs.subscribed();
        assertNotEquals(first, again);
        theirs.say(order("snapshot", ", \"reason\": \"subscribed\"", again));
        assertEquals("snapshot client_requested [\"" + mine + "\"]", of(one.next(), "type", "reason", "subscriptions"));
        one.ask(command("resync", "r2", mine));
        assertEquals("r2 rate_limited", of(one.next(), "id", "code"));
        one.ask(command("resync", "r3", "invented"));
        assertEquals("r3 not_found", of(one.next(), "id", "code"));
    }

    @Test
    void aRefusedSubscriptionIsToldAndTheConnectionStays() throws Exception {
        var app = app();
        var phone = app.phone(app.signIn(), "market");
        fake.socket("market", 1).refuses = "nonsense";
        phone.ask("{\"op\": \"subscribe\", \"id\": \"bad\", \"channels\": [\"nonsense\"]}");
        assertEquals("error bad not_found", of(phone.next(), "type", "id", "code"));
        phone.subscribe("quotes", AAPL);
        phone.ask("{\"op\": \"dance\", \"id\": \"d\"}");
        assertEquals("d invalid_command", of(phone.next(), "id", "code"));
        phone.ask("{\"op\": \"ping\", \"id\": \"p\"}");
        assertEquals("pong p", of(phone.next(), "type", "id"));
        assertEquals(1, fake.connections("market"));
        phone.ask("no JSON");
        assertEquals(4400, phone.closed());
    }

    @Test
    void yourOwnCodeHearsWithNoDeviceConnected() throws Exception {
        app(withOwnCode().alwaysOn(true)).signIn();
        var trading = fake.socket("trading", 1);
        trading.say(order("order", "", trading.subscribed()));
        Until.it("an order", () -> heard.equals(List.of("order")));
        var market = fake.socket("market", 1);
        market.say(quote("AAPL", market.subscribed()));
        Until.it("a price", () -> heard.equals(List.of("order", "quote")));
        assertEquals(1, fake.to("/v1/account").size());
    }

    @Test
    void anErrorInYourOwnCodeDoesNotStopTheServer() throws Exception {
        var app = app(withOwnCode().alwaysOn(true).happened((who, event) -> {
            heard.add(event.getType().getValue());
            throw new IllegalStateException("your code is wrong");
        }));
        var token = app.signIn();
        var trading = fake.socket("trading", 1);
        var id = trading.subscribed();
        trading.say(order("order", "", id));
        trading.say(order("order", "", id));
        Until.it("two orders", () -> heard.size() == 2);
        assertEquals(200, app.get("/hello", token).statusCode());
    }

    @Test
    void aLostConnectionDisconnectsTheDevicesAndComesBack() throws Exception {
        var app = app(withOwnCode().alwaysOn(true));
        var token = app.signIn();
        var phone = app.phone(token, "trading");
        phone.subscribe("orders", "");
        fake.socket("trading", 1).close();
        assertEquals("goodbye going_away 1000", of(phone.next(), "type", "reason", "reconnect_after_ms"));
        assertEquals(4503, phone.closed());
        var again = fake.socket("trading", 2);
        again.say(order("order", "", again.subscribed()));
        Until.it("an order after the connection was lost", () -> heard.equals(List.of("order")));
        app.phone(token, "trading").subscribe("orders", "");
        assertEquals(2, fake.connections("trading"));
    }

    @Test
    void signingOutEndsTheLiveDataOfThatDeviceAlone() throws Exception {
        var app = app();
        var mine = app.signIn();
        var other = app.signIn();
        var one = app.phone(mine, "trading");
        var two = app.phone(other, "trading");
        assertEquals(1, fake.connections("trading"));
        app.signOut(mine);
        assertEquals(4403, one.closed());
        two.subscribe("orders", "");
        app.signOut(other);
        assertEquals(4403, two.closed());
        fake.socket("trading", 1).waitForEnd();
    }

    @Test
    void theOthersGoOnWithATokenThatStillWorks() throws Exception {
        var app = app();
        var first = app.signIn();
        app.phone(first, "trading");
        var second = app.signIn();
        var two = app.phone(second, "trading");
        var connection = fake.socket("trading", 1);
        assertEquals("access-1", connection.token);
        fake.refused.add("access-1");
        connection.close();
        assertEquals(4503, two.closed());
        // The first sign-in is over at TradersPost, so the connection is made with the second.
        assertEquals("access-2", fake.socket("trading", 2).token);
        app.phone(second, "trading").subscribe("orders", "");
        assertEquals(401, app.get("/v1/account", first).statusCode());
    }

    @Test
    void aTicketOpensOneConnectionToItsOwnEndpoint() throws Exception {
        var app = app();
        var token = app.signIn();
        var ticket = app.ticket(token, "trading");
        for (var with : List.of(
                List.of(ticket, "market"),
                List.of(ticket, "trading"),
                List.of("invented", "trading"),
                List.of(token, "trading"))) {
            var no = assertThrows(CompletionException.class, () -> app.dial(with.getFirst(), with.getLast()));
            assertEquals(
                    401,
                    ((WebSocketHandshakeException) no.getCause()).getResponse().statusCode());
        }
        app.dial(app.ticket(token, "trading"), "trading");
    }

    @Test
    void aDeviceGoesOnWithATicketOfItsOwn() throws Exception {
        var app = app();
        var mine = app.signIn();
        var other = app.signIn();
        var phone = app.phone(mine, "market");
        var ask = "{\"op\": \"reauthorize\", \"id\": \"a\", \"ticket\": \"%s\"}";
        phone.ask(ask.formatted(app.ticket(mine, "market")));
        assertEquals("reauthorized a", of(phone.next(), "type", "id"));
        for (var ticket : List.of("invented", app.ticket(other, "market"), app.ticket(mine, "trading"))) {
            phone.ask(ask.formatted(ticket));
            assertEquals("a invalid_ticket", of(phone.next(), "id", "code"));
        }
    }

    @Test
    void theClientNeverGetsATicketOrAnAddressOfTradersPost() throws Exception {
        var app = app();
        var answer =
                app.call("POST", "/v1/streaming/sessions", app.signIn(), "{}").body();
        assertFalse(answer.contains("access-1") || answer.contains("/socket/"), answer);
        assertTrue(answer.contains("ws://server.test/stream/market"), answer);
        assertTrue(answer.contains("\"extra\":{}"), answer);
        assertTrue(answer.contains("\"limits\":{\"max_connections\":2"), answer);
    }

    @Test
    void aSessionThatCannotBeReadIsNotPassedOn() throws Exception {
        var app = app();
        var token = app.signIn();
        for (var odd : List.of(
                "{\"endpoints\": [{\"ticket\": \"theirs\"}]}",
                "{\"endpoints\": {\"market\": [\"theirs\"]}}",
                "theirs")) {
            fake.odd = odd;
            var answer = app.call("POST", "/v1/streaming/sessions", token, "{}");
            assertEquals(502, answer.statusCode());
            assertFalse(answer.body().contains("theirs"), answer.body());
        }
    }

    @Test
    void aDeviceThatDoesNotReadIsDropped() throws Exception {
        var app = app();
        var token = app.signIn();
        var slow = app.phone(token, "market");
        var quick = app.phone(token, "market");
        var theirs = fake.socket("market", 1);
        slow.subscribe("quotes", AAPL);
        var quickId = quick.subscribe("quotes", MSFT);
        var first = theirs.subscribed();
        var second = theirs.subscribed();
        // The slow one is not read, so its messages stay with this server once the buffers of the computer are full.
        var text = "x".repeat(20_000);
        for (var sent = 0; sent < 3000; sent++) {
            theirs.say("{\"type\":\"quote\",\"subscriptions\":[\"" + first + "\"],\"text\":\"" + text + "\"}");
        }
        theirs.say(quote("MSFT", second));
        assertEquals(quote("MSFT", quickId), quick.text());
        // What it had asked for is over, so it was cut off.
        assertEquals(first, of(theirs.next("unsubscribe"), "subscription_id"));
    }

    // --- Asleep or always on ---

    @Test
    void itSleepsWhenNoClientIsConnected() throws Exception {
        var app = app(withOwnCode(), times(200, 60_000, 15_000, 60_000));
        var token = app.signIn();
        assertEquals(200, app.get("/hello", token).statusCode());
        Thread.sleep(100);
        assertEquals(0, fake.connections("trading"));
        for (var time = 1; time <= 2; time++) {
            var phone = app.phone(token, "trading");
            var trading = fake.socket("trading", time);
            var market = fake.socket("market", time);
            trading.say(order("order", "", trading.subscribed()));
            var count = time;
            Until.it("an order", () -> heard.size() == count);
            phone.close();
            trading.waitForEnd();
            market.waitForEnd();
        }
    }

    @Test
    void aClientThatComesBackSoonFindsTheSameConnection() throws Exception {
        var app = app(with(), times(500, 60_000, 15_000, 60_000));
        var token = app.signIn();
        app.phone(token, "trading").close();
        Thread.sleep(200);
        var phone = app.phone(token, "trading");
        Thread.sleep(600);
        phone.subscribe("orders", "");
        assertEquals(1, fake.connections("trading"));
    }

    @Test
    void subscribingOutsideYourOwnCodeDoesNothing() throws Exception {
        var app = app(with().allow(new Allow("POST", "/v1/orders"))
                .before(change -> change.who().subscribe(StreamSubscription.orders())));
        assertEquals(201, app.call("POST", "/v1/orders", app.signIn(), "{}").statusCode());
        Thread.sleep(50);
        assertEquals(0, fake.connections("trading"));
    }
}
