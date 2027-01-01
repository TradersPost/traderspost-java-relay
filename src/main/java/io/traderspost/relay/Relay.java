package io.traderspost.relay;

import io.traderspost.Scope;
import io.traderspost.TradersPostException;
import io.traderspost.stream.StreamEvent;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What stands between the client of an app and TradersPost, in the server of that app.
 *
 * <p>To the client it looks like TradersPost, so the client uses the TradersPost SDK as always, with another address. The sign-in, the calls and
 * the live data all go through it, and code of yours can stand in the way of a call, hear what happens and act on it, also when no client is there.
 *
 * <p>Your code runs in virtual threads, so it may wait, such as for a database. It connects to nothing before it is needed.
 */
public final class Relay implements AutoCloseable {
    private static final Duration LONGEST_STOP = Duration.ofSeconds(30);
    private static final Pattern PART = Pattern.compile("\\{([A-Za-z][A-Za-z0-9]*)}");

    /** Code of yours that is given something. What it throws is logged, or is the answer when it stands in the way of a call. */
    @FunctionalInterface
    public interface Hook<T> {
        /** Runs it. */
        void run(T with) throws Exception;
    }

    /** Code of yours that hears live data. */
    @FunctionalInterface
    public interface Happened {
        /** Hears one message. */
        void happened(Person who, StreamEvent event) throws Exception;
    }

    /** A call of your own. */
    @FunctionalInterface
    public interface Call {
        /** Answers it. Throw {@link Refused} to say no. */
        Answer answer(Request request, Person who) throws Exception;
    }

    private record Own(String method, Pattern path, List<String> parts, Call call) {}

    final Logger log = LoggerFactory.getLogger(Relay.class);
    final Devices devices;
    private final People people;
    private final SignIns signIns;
    private final Calls calls;
    private final List<Own> own = new CopyOnWriteArrayList<>();
    private WebServer server;
    private boolean closed;

    Relay(Builder with, Times times) {
        var api = new Api(with.api, with.http);
        var vault = new Vault(with.store, with.secret, times, log);
        people = new People(with, api, vault, times, log);
        signIns = new SignIns(with, api, vault, people, times, log);
        devices = new Devices(people, with.address);
        calls = new Calls(with, api, people, devices, log);
        if (with.alwaysOn) {
            people.work("watch", people::watch);
        }
    }

    /** Says what the app wants. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Adds a call of your own, for people who are signed in, such as {@code GET /hello}. In {@code GET /notes/{id}} the id is {@code
     * request.part("id")}.
     */
    public void handle(String call, Call answer) {
        var at = call.indexOf(' ');
        if (at < 1 || !call.startsWith("/", at + 1)) {
            throw new IllegalArgumentException("Write it as \"GET /hello\".");
        }
        var parts = new ArrayList<String>();
        var path = new StringBuilder();
        var rest = at + 1;
        for (var found = PART.matcher(call); found.find(); rest = found.end()) {
            path.append(Pattern.quote(call.substring(rest, found.start()))).append("([^/]+)");
            parts.add(found.group(1));
        }
        path.append(Pattern.quote(call.substring(rest)));
        own.add(new Own(call.substring(0, at), Pattern.compile(path.toString()), List.copyOf(parts), answer));
    }

    /**
     * Starts to listen, and says where. Port 0 takes any that is free. The process then stays until {@link #close}.
     *
     * @param host such as {@code 0.0.0.0} for everybody, or {@code 127.0.0.1} for this computer only
     */
    public synchronized InetSocketAddress listen(String host, int port) {
        if (server != null || closed) {
            throw new IllegalStateException("It listens once.");
        }
        server = new WebServer(this, host, port);

        return server.start();
    }

    /**
     * Ends the connections, and returns when your own code has stopped for everybody, so that another process can go on with it at once. The calls
     * that are under way get their answer. It takes 30 seconds at most.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        var started = System.nanoTime();
        if (server != null) {
            server.close();
        }
        try {
            people.stop(LONGEST_STOP);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        if (server != null) {
            var left = LONGEST_STOP.minus(Times.since(started));
            server.stop(left.isNegative() ? Duration.ZERO : left);
        }
    }

    // --- Answers ---

    static Refused nothingHere() {
        return new Refused(404, "not_found", "There is nothing here.");
    }

    static Refused notDone() {
        return new Refused(502, "traderspost_failed", "TradersPost did not do this.");
    }

    interface Work {
        Answer run() throws Exception;
    }

    Answer answer(Request request) {
        if (request.method().equals("OPTIONS")
                && request.header("Access-Control-Request-Method").isPresent()) {
            return open(Answer.empty(204)
                    .with("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE")
                    .with(
                            "Access-Control-Allow-Headers",
                            request.header("Access-Control-Request-Headers").orElse(""))
                    .with("Access-Control-Max-Age", "600"));
        }

        return guard(() -> open(route(request)));
    }

    /** Any page may ask, as only the client has a token. There are no cookies. */
    private static Answer open(Answer answer) {
        return answer.with("Access-Control-Allow-Origin", "*").with("Access-Control-Expose-Headers", "*");
    }

    /** What goes wrong is an answer too. */
    Answer guard(Work work) {
        try {
            return work.run();
        } catch (Exception failed) {
            return open(refused(failed).answer());
        }
    }

    private Refused refused(Exception failed) {
        if (failed instanceof Refused no) {
            return no;
        }
        if (failed instanceof StoreFailed) {
            log.error("The store did not answer", failed.getCause());

            return Refused.notReady();
        }
        if (failed instanceof TradersPostException error) {
            // The SDK asked this server for a token, and there was none.
            if (error.getCause() instanceof Refused || error.getCause() instanceof StoreFailed) {
                return refused((RuntimeException) error.getCause());
            }
            // TradersPost refused a call of your own, or did not answer.
            var status = error.getStatus();

            return status >= 400
                    ? new Refused(status, "traderspost_failed", notDone().getMessage())
                    : notDone();
        }
        log.error("A request failed", failed);

        return new Refused(500, "failed", "This did not work.");
    }

    private Answer route(Request request) throws Exception {
        if (request.path().startsWith("/v1/")) {
            return calls.passOn(request);
        }

        return switch (request.method() + " " + request.path()) {
            case "GET /.well-known/oauth-authorization-server" -> signIns.about();
            case "POST /oauth/register" -> SignIns.register();
            case "GET /oauth/authorize" -> signIns.authorize(request);
            case "GET /oauth/back" -> signIns.comeBack(request);
            case "POST /oauth/token" -> signIns.token(request);
            case "POST /oauth/revoke" -> signIns.revoke(request);
            default -> ownCall(request);
        };
    }

    private Answer ownCall(Request request) throws Exception {
        for (var one : own) {
            var found = one.path.matcher(request.path());
            if (one.method.equals(request.method()) && found.matches()) {
                var parts = new HashMap<String, String>();
                for (var at = 0; at < one.parts.size(); at++) {
                    parts.put(one.parts.get(at), decoded(found.group(at + 1)));
                }
                var who = people.sessions.of(request);
                // Renewed here if needed, so that a sign-in that has ended is a 401 and not a failed call.
                var ignored = who.accessToken();

                return one.call.answer(request.with(Map.copyOf(parts)), people.joined(who));
            }
        }
        throw nothingHere();
    }

    private static String decoded(String part) {
        try {
            return URLDecoder.decode(part.replace("+", "%2B"), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException unreadable) {
            throw nothingHere();
        }
    }

    /** What an app decides. */
    public static final class Builder {
        String name = "";
        String api = "https://api.traderspost.io";
        String address = "";
        List<String> clientAddresses = List.of();
        List<Scope> scopes = List.of();
        final List<Allow> allowed = new ArrayList<>();
        Store store;
        String secret;
        boolean alwaysOn;
        Hook<Person> start;
        Happened happened;
        Hook<Change> before;
        Hook<Change> after;
        HttpClient http;

        private Builder() {}

        /** What people see when they allow the app. */
        public Builder name(String name) {
            this.name = name;
            return this;
        }

        /** The address of TradersPost, for the sandbox or a test. Without it, it is the live one. */
        public Builder api(String api) {
            this.api = api;
            return this;
        }

        /** The public address of this server. */
        public Builder address(String address) {
            this.address = address;
            return this;
        }

        /** Where a sign-in may go back to. */
        public Builder clientAddresses(String... addresses) {
            this.clientAddresses = List.of(addresses);
            return this;
        }

        /** What the client may ask for. */
        public Builder scopes(Scope... scopes) {
            this.scopes = List.of(scopes);
            return this;
        }

        /** The calls that the client may make. Anything else is refused. */
        public Builder allow(Allow... calls) {
            allowed.addAll(List.of(calls));
            return this;
        }

        /**
         * Keeps the sign-ins, so that they are still there after this server slept or started again, and shares them between processes. Without one
         * they are in memory, which is for your own computer.
         *
         * @param secret encrypts what goes into the store: 32 characters or more, and the same in every process. With another one people sign in
         *     again.
         */
        public Builder store(Store store, String secret) {
            this.store = store;
            this.secret = secret;
            return this;
        }

        /**
         * Keeps your own code running for everybody who is signed in, with no client connected. It needs a host that does not sleep. Without it your
         * own code runs while a client of the person is connected, and then this server holds nothing open and can sleep.
         */
        public Builder alwaysOn(boolean alwaysOn) {
            this.alwaysOn = alwaysOn;
            return this;
        }

        /**
         * Called when your own code begins for a person, before anything is heard: each time a client connects after there was none, and when it is
         * always on at the sign-in and when a process starts. Call {@link Person#subscribe} in it. With more than one process it runs in one of them.
         */
        public Builder start(Hook<Person> start) {
            this.start = start;
            return this;
        }

        /**
         * Called with what {@link Person#subscribe} asked for, one message after the other. For one person it is never called twice at a time. Its
         * thread is interrupted when your own code must stop for the person, as another process may go on with it.
         */
        public Builder happened(Happened happened) {
            this.happened = happened;
            return this;
        }

        /** Called before the client changes something. It can change the body, or refuse the call with {@link Refused}. */
        public Builder before(Hook<Change> before) {
            this.before = before;
            return this;
        }

        /** Called when TradersPost answered. */
        public Builder after(Hook<Change> after) {
            this.after = after;
            return this;
        }

        /**
         * Sends the calls. Leave it out: the one that is made here never sends a call twice. One of your own must not follow redirects.
         */
        public Builder httpClient(HttpClient http) {
            this.http = http;
            return this;
        }

        /** Makes the relay. */
        public Relay build() {
            return build(Times.USUAL);
        }

        Relay build(Times times) {
            if (!address.startsWith("http://") && !address.startsWith("https://")) {
                throw new IllegalArgumentException("The address of this server begins with https:// or http://.");
            }
            if ((start == null) != (happened == null)) {
                throw new IllegalArgumentException("Your own code needs both start and happened.");
            }

            return new Relay(this, times);
        }
    }
}
