package io.traderspost.relay;

import java.util.HashMap;
import java.util.List;
import java.util.regex.Pattern;
import org.slf4j.Logger;

/** Passes the allowed calls on to TradersPost. */
final class Calls {
    private static final List<String> SENT_ON = List.of("Accept", "Content-Type", "Idempotency-Key");
    private static final List<String> SENT_BACK = List.of("Content-Type", "Retry-After", "X-Request-Id");

    /** A path with . or .. in it leads somewhere else than it looks, whatever the allowed calls say. In %2e there is a dot, and in %2f a slash. */
    private static final Pattern ELSEWHERE =
            Pattern.compile("%2e|(?:^|[/\\\\]|%2f|%5c)\\.\\.?(?:$|[/\\\\]|%2f|%5c)", Pattern.CASE_INSENSITIVE);

    private final List<Allow> allowed;
    private final Relay.Hook<Change> before;
    private final Relay.Hook<Change> after;
    private final Api api;
    private final People people;
    private final Devices devices;
    private final Logger log;

    Calls(Relay.Builder with, Api api, People people, Devices devices, Logger log) {
        this.allowed = List.copyOf(with.allowed);
        this.before = with.before;
        this.after = with.after;
        this.api = api;
        this.people = people;
        this.devices = devices;
        this.log = log;
    }

    Answer passOn(Request request) throws Exception {
        var who = people.sessions.of(request);
        var method = request.method();
        var path = request.path();
        if (ELSEWHERE.matcher(path).find() || allowed.stream().noneMatch(one -> one.matches(method, path))) {
            throw new Refused(403, "not_allowed_here", "The server of this app does not pass on this call.");
        }
        var body = request.body();
        // Opening live data changes nothing, and is not for your own code.
        var opening = method.equals("POST") && path.equals("/v1/streaming/sessions");
        Change change = null;
        if (!method.equals("GET") && !opening && (before != null || after != null)) {
            change = new Change(people.joined(who), method, path, body);
            if (before != null) {
                before.run(change);
                body = change.bytes();
            }
        }
        var headers = new HashMap<String, String>();
        SENT_ON.forEach(name -> request.header(name).ifPresent(value -> headers.put(name, value)));
        headers.put("Authorization", "Bearer " + who.accessToken());
        var target = request.query().isEmpty() ? path : path + "?" + request.query();
        var got = api.send(method, target, headers, body);
        if (opening && got.statusCode() == 201) {
            return devices.session(who, got.body());
        }
        if (change != null && after != null) {
            change.answered(got.statusCode(), got.body());
            try {
                after.run(change);
            } catch (Exception failed) {
                // The call was made: the client must hear what came of it.
                log.error("Your own code failed", failed);
            }
        }
        var answer = Answer.of(got.statusCode(), got.body());
        for (var name : SENT_BACK) {
            var value = got.headers().firstValue(name);
            answer = value.isPresent() ? answer.with(name, value.get()) : answer;
        }

        return answer;
    }
}
