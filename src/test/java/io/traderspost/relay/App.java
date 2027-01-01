package io.traderspost.relay;

import io.traderspost.OAuth;
import io.traderspost.Scope;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Assertions;

/** One process of the app, and the client that calls it. Those with the same store and secret share the sign-ins. */
final class App implements AutoCloseable {
    static final String CLIENT = "com.example.app://signed-in";
    static final String SECRET = "0123456789abcdef0123456789abcdef";
    static final String VERIFIER = "v".repeat(43);

    final Relay relay;
    final String address;
    private final FakeTradersPost fake;
    private final HttpClient http = HttpClient.newHttpClient();

    /** An app that makes its relay, with what the tests have in common. */
    static Relay.Builder with(FakeTradersPost fake) {
        return Relay.builder()
                .name("test")
                .api(fake.web.address)
                // All processes of an app have one address.
                .address("http://server.test")
                .clientAddresses(CLIENT, "http://localhost/")
                .allow(new Allow("GET", "/v1(/[A-Za-z0-9%][A-Za-z0-9._~:=!%-]*)+"))
                .allow(new Allow("POST", "/v1/streaming/sessions"))
                .scopes(
                        Scope.READ_ACCOUNT,
                        Scope.READ_TRADING,
                        Scope.WRITE_TRADING_PAPER,
                        Scope.STREAM_MARKET,
                        Scope.STREAM_TRADING);
    }

    App(FakeTradersPost fake, Relay.Builder with, Times times) {
        this.fake = fake;
        relay = with.build(times);
        relay.handle(
                "GET /hello",
                (request, who) ->
                        Answer.json(Map.of("hello", who.client().account().get().getName())));
        relay.handle("GET /notes/{id}", (request, who) -> Answer.json(Map.of("id", request.part("id"))));
        address = "http://127.0.0.1:" + relay.listen("127.0.0.1", 0).getPort();
    }

    @Override
    public void close() {
        relay.close();
    }

    HttpRequest.Builder request(String path, String token) {
        return HttpRequest.newBuilder(URI.create(address + path))
                .header("Authorization", "Bearer " + token)
                .header("Idempotency-Key", "one")
                .header(
                        "Content-Type",
                        path.startsWith("/oauth/") ? "application/x-www-form-urlencoded" : "application/json");
    }

    HttpResponse<String> call(String method, String path, String token, String body) throws Exception {
        return http.send(
                request(path, token)
                        .method(method, BodyPublishers.ofString(body))
                        .build(),
                BodyHandlers.ofString());
    }

    HttpResponse<String> get(String path, String token) throws Exception {
        return call("GET", path, token, "");
    }

    // --- The sign-in ---

    private static String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    HttpResponse<String> ask(String clientAddress, String scope) throws Exception {
        return get(
                "/oauth/authorize?state=mine&code_challenge_method=S256&code_challenge=" + OAuth.codeChallenge(VERIFIER)
                        + "&redirect_uri=" + encoded(clientAddress) + "&scope=" + encoded(scope),
                "");
    }

    /** What an answer that sends the person on has in its address. */
    static String told(HttpResponse<String> answer, String name) {
        var location = answer.headers().firstValue("Location").orElse("");
        var request =
                new Request("GET", "/", location.substring(location.indexOf('?') + 1), any -> null, () -> new byte[0]);

        return request.query(name).orElse("");
    }

    String state() throws Exception {
        return told(ask(CLIENT, "read:account"), "state");
    }

    /** TradersPost sends the person back. */
    HttpResponse<String> comeBack(String state, String result) throws Exception {
        return get("/oauth/back?state=" + encoded(state) + "&iss=" + encoded(fake.web.address) + "&" + result, "");
    }

    String code() throws Exception {
        return told(comeBack(state(), "code=tp-code"), "code");
    }

    HttpResponse<String> take(String code, String verifier) throws Exception {
        return call(
                "POST",
                "/oauth/token",
                "",
                "code=" + encoded(code) + "&redirect_uri=" + encoded(CLIENT) + "&code_verifier=" + verifier);
    }

    String signIn() throws Exception {
        var taken = take(code(), VERIFIER);
        Assertions.assertEquals(200, taken.statusCode(), taken.body());

        return Json.text(Json.MAPPER.readTree(taken.body()), "access_token");
    }

    int signOut(String token) throws Exception {
        return call("POST", "/oauth/revoke", "", "token=" + encoded(token)).statusCode();
    }

    // --- The live data ---

    String ticket(String token, String endpoint) throws Exception {
        var answer = call("POST", "/v1/streaming/sessions", token, "{}");
        Assertions.assertEquals(201, answer.statusCode(), answer.body());

        return Json.text(Json.MAPPER.readTree(answer.body()).at("/endpoints/" + endpoint), "ticket");
    }

    /** A device connects, as a browser does. */
    Phone dial(String ticket, String endpoint) {
        var phone = new Phone();
        phone.socket = http.newWebSocketBuilder()
                .subprotocols("traderspost.v1", "ticket." + ticket)
                .buildAsync(URI.create(address.replace("http:", "ws:") + "/stream/" + endpoint), phone)
                .join();
        Assertions.assertEquals("traderspost.v1", phone.socket.getSubprotocol());

        return phone;
    }

    Phone phone(String token, String endpoint) throws Exception {
        var phone = dial(ticket(token, endpoint), endpoint);
        Assertions.assertEquals("hello", Json.text(phone.next(), "type"));

        return phone;
    }
}
