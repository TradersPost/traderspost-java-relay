package io.traderspost.relay;

import io.traderspost.OAuth;
import io.traderspost.Scope;
import io.traderspost.TradersPostException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.slf4j.Logger;

/**
 * The sign-in, as the client sees it.
 *
 * <p>To the client this server looks like TradersPost. But the tokens of TradersPost stay here. The client gets a token of this server, which
 * opens nothing else. It is sent in a header and never in a cookie, so no other page can use it and there is nothing to forge.
 */
final class SignIns {
    private static final Pattern HERE = Pattern.compile("(http://(?:localhost|127\\.0\\.0\\.1))(?::[0-9]+)?/?");

    /**
     * What is kept while the person is at TradersPost: what the client asked, and what this server asked for it. With the tokens it is what a code
     * of this server stands for.
     */
    private record Begun(
            String clientAddress,
            String clientState,
            String clientChallenge,
            Registered app,
            String state,
            String verifier,
            Tokens tokens) {
        Begun with(Tokens given) {
            return new Begun(clientAddress, clientState, clientChallenge, app, state, verifier, given);
        }
    }

    private final String name;
    private final String address;
    private final List<String> clientAddresses;
    private final List<Scope> scopes;
    private final boolean alwaysOn;
    private final Api api;
    private final Vault vault;
    private final People people;
    private final Times times;
    private final Logger log;
    /** Held while this server registers, so that it does so once. */
    private final ReentrantLock registering = new ReentrantLock();

    SignIns(Relay.Builder with, Api api, Vault vault, People people, Times times, Logger log) {
        this.name = with.name;
        this.address = Api.withoutSlash(with.address);
        this.clientAddresses =
                with.clientAddresses.stream().map(SignIns::withoutPort).toList();
        this.scopes = with.scopes;
        this.alwaysOn = with.alwaysOn;
        this.api = api;
        this.vault = vault;
        this.people = people;
        this.times = times;
        this.log = log;
    }

    Answer about() {
        var at = address + "/oauth";
        var all = new LinkedHashMap<String, Object>();
        all.put("issuer", address);
        all.put("authorization_endpoint", at + "/authorize");
        all.put("token_endpoint", at + "/token");
        all.put("registration_endpoint", at + "/register");
        all.put("revocation_endpoint", at + "/revoke");
        all.put("response_types_supported", List.of("code"));
        all.put("grant_types_supported", List.of("authorization_code"));
        all.put("code_challenge_methods_supported", List.of("S256"));
        all.put("token_endpoint_auth_methods_supported", List.of("none"));
        all.put("authorization_response_iss_parameter_supported", true);

        return Answer.json(all);
    }

    /** There is one client, this app's own. */
    static Answer register() {
        return Answer.json(201, Map.of("client_id", "client", "token_endpoint_auth_method", "none"));
    }

    /** Sends the person on to TradersPost. The client proves with its challenge that it is the one that asked. */
    Answer authorize(Request asked) {
        var clientAddress = asked.query("redirect_uri").orElse("");
        if (!clientAddresses.contains(withoutPort(clientAddress))) {
            throw new Refused(400, "invalid_request", "This address is not one of the client of this app.");
        }
        var challenge = asked.query("code_challenge").orElse("");
        if (!asked.query("code_challenge_method").orElse("").equals("S256") || challenge.isEmpty()) {
            throw new Refused(400, "invalid_request", "A sign-in needs a code challenge.");
        }
        var app = registration();
        var wanted = Arrays.asList(asked.query("scope").orElse("").split("\\s+", -1));
        var granted = scopes.stream()
                .filter(scope -> wanted.contains(scope.getValue()))
                .toList();
        var ours = api.oauth(app)
                .newAuthorizationRequest(
                        address + "/oauth/back", granted.isEmpty() ? List.of(Scope.READ_ACCOUNT) : granted);
        var begun = new Begun(
                clientAddress,
                asked.query("state").orElse(""),
                challenge,
                app,
                ours.getState(),
                ours.getCodeVerifier(),
                null);
        // In the store, as this server can fall asleep or the person can come back to another process.
        vault.save("signin/" + Secret.hash(ours.getState()), begun, times.in(Times.SIGN_IN));

        return Answer.redirect(ours.getUrl());
    }

    /** TradersPost sends the person here. The tokens stay, and the client gets a code of this server. */
    Answer comeBack(Request asked) {
        var begun = vault.take("signin/" + Secret.hash(asked.query("state").orElse("")), Begun.class)
                .orElseThrow(() -> new Refused(400, "invalid_request", "This sign-in is over. Start it again."));
        var answer = new LinkedHashMap<String, String>();
        answer.put("state", begun.clientState);
        answer.put("iss", address);
        try {
            var back = address + "/oauth/back";
            var code = OAuth.parseCallback(back + "?" + asked.query(), begun.state, begun.app.issuer());
            var given = Tokens.of(api.oauth(begun.app).exchange(code, back, begun.verifier));
            var ours = Secret.make();
            vault.save("code/" + Secret.hash(ours), begun.with(given), times.in(Times.SIGN_IN));
            vault.save(registeredAt(), begun.app, times.in(Times.REGISTERED));
            answer.put("code", ours);
        } catch (TradersPostException failed) {
            var refused = "access_denied".equals(failed.getCode());
            if (!refused) {
                log.warn("A sign-in did not work: {}", failed.getMessage());
            }
            answer.put("error", refused ? "access_denied" : "server_error");
        }
        var query = answer.entrySet().stream()
                .map(one -> one.getKey() + "=" + URLEncoder.encode(one.getValue(), StandardCharsets.UTF_8))
                .collect(Collectors.joining("&"));

        return Answer.redirect(begun.clientAddress + (begun.clientAddress.contains("?") ? "&" : "?") + query);
    }

    /** Takes the code, once, for a token of this server. */
    Answer token(Request asked) {
        var form = asked.form();
        var begun = vault.take("code/" + Secret.hash(form.apply("code")), Begun.class)
                .orElse(null);
        if (begun == null
                || begun.tokens == null
                || !begun.clientAddress.equals(form.apply("redirect_uri"))
                || !Secret.same(OAuth.codeChallenge(form.apply("code_verifier")), begun.clientChallenge)) {
            return Answer.json(400, Map.of("error", "invalid_grant"));
        }
        var token = Secret.make();
        var made = new Saved(begun.app, begun.tokens, times.in(Times.SESSION));
        vault.save("session/" + Secret.hash(token), made, made.ends());
        var who = people.sessions.remember(Secret.hash(token), made);
        if (alwaysOn) {
            // Your own code starts at the sign-in, and not only when the client first asks for something.
            Thread.startVirtualThread(() -> people.joinQuietly(who));
        }
        var answer = new LinkedHashMap<String, Object>();
        answer.put("access_token", token);
        answer.put("token_type", "Bearer");
        answer.put("expires_in", Times.SESSION.toSeconds());
        answer.put("scope", String.join(" ", begun.tokens.scopes()));

        return Answer.json(answer).with("Cache-Control", "no-store");
    }

    /** Signs out: here, and at TradersPost. */
    Answer revoke(Request asked) {
        people.sessions
                .find(Secret.hash(asked.form().apply("token")), false)
                .ifPresent(who -> vault.alone("renew/" + who.key, Times.RENEWAL, () -> {
                    // From the store, as another process may have renewed the tokens.
                    var now = vault.load(who.at(), Saved.class);
                    people.sessions.forget(who);
                    now.ifPresent(this::revoke);

                    return who;
                }));

        return Answer.empty(200);
    }

    private void revoke(Saved is) {
        var tokens = is.tokens();
        api.oauth(is.app()).revoke(tokens.refresh() == null ? tokens.access() : tokens.refresh());
    }

    /** Makes this server known to TradersPost, at the first sign-in. */
    private Registered registration() {
        registering.lock();
        try {
            var known = vault.load(registeredAt(), Registered.class);
            if (known.isPresent()) {
                return known.get();
            }
            var oauth = api.oauth();
            var at = oauth.discover();
            var made = OAuth.builder()
                    .baseUrl(api.address)
                    .httpClient(api.http)
                    .timeout(Duration.ofSeconds(Times.CALL.toSeconds()))
                    .withMetadata(at)
                    .build()
                    .register(name, List.of(address + "/oauth/back"));
            var app = new Registered(
                    made.getClientId(),
                    at.getIssuer(),
                    at.getAuthorizationEndpoint(),
                    at.getTokenEndpoint(),
                    at.getRevocationEndpoint());
            vault.save(registeredAt(), app, times.in(Times.REGISTERED));

            return app;
        } finally {
            registering.unlock();
        }
    }

    /** Where the store has this server as an app. It is another app when its address changes. */
    private String registeredAt() {
        return "app/" + Secret.hash(api.address + " " + address + " " + name);
    }

    /** On this computer the port can change, so it does not count there. */
    private static String withoutPort(String address) {
        var here = HERE.matcher(address);

        return here.matches() ? here.group(1) + "/" : address;
    }
}
