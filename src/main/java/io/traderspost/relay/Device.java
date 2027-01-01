package io.traderspost.relay;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.stream.StreamEndpoint;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session.Listener;

/** The connection of a device. It has a thread that writes. What the device asks is read one by one, in the threads of Jetty. */
final class Device implements Listener {
    /** A device shows this often that it may still see the account: TradersPost is asked with the token of that device. */
    private static final Duration LASTS = Duration.ofMinutes(15);
    /** A device pings every 20 seconds or so. */
    private static final Duration SILENT = Duration.ofSeconds(75);
    /** How long a device waits for the connection to TradersPost. */
    private static final Duration HELLO = Duration.ofSeconds(10);
    /** What a device may be behind before it is cut off. It then connects again and gets a snapshot. */
    private static final int BEHIND = 1024;

    private static final Duration SLOWEST_WRITE = Duration.ofSeconds(10);
    /** TradersPost answers a repeated resync within 5 seconds with a refusal, and so does this server. */
    private static final Duration RESYNC_EVERY = Duration.ofSeconds(5);

    final Session who;
    /** By what the device calls them. They and the numbers are under the lock of the line. */
    final Map<String, DeviceSubscription> subscriptions = new HashMap<>();

    /** Each device gets numbers of its own, without the gaps that the messages of others would leave. */
    private final Map<String, Long> numbers = new HashMap<>();

    private int count;

    private final Member member;
    private final StreamEndpoint endpoint;
    private final Devices devices;
    private final LinkedBlockingQueue<String> unsent = new LinkedBlockingQueue<>(BEHIND);
    private final CompletableFuture<Ending> ended = new CompletableFuture<>();
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private org.eclipse.jetty.websocket.api.Session socket;
    private Line line;
    /** When the device last said something, and when it last showed that it is signed in, as {@link System#nanoTime}. */
    private volatile long heard = System.nanoTime();

    private volatile long shown = System.nanoTime();

    Device(Session who, Member member, StreamEndpoint endpoint, Devices devices) {
        this.who = who;
        this.member = member;
        this.endpoint = endpoint;
        this.devices = devices;
    }

    // --- Its connection ---

    @Override
    public void onWebSocketOpen(org.eclipse.jetty.websocket.api.Session opened) {
        socket = opened;
        member.people.work("device", this::serve);
    }

    @Override
    public void onWebSocketClose(int code, String reason, Callback done) {
        closed.complete(null);
        end(Ending.CLOSED);
        done.succeed();
    }

    @Override
    public void onWebSocketError(Throwable error) {
        end(Ending.CLOSED); // the device is gone, or sent too much
    }

    private void serve() {
        line = member.arrived(this, endpoint);
        if (line == null) {
            end(Ending.REMOVED);
            part(false);

            return;
        }
        var checks = Thread.ofVirtual().name("traderspost-relay-check").start(this::check);
        var greeted = false;
        try {
            greeted = greet();
            if (greeted) {
                socket.demand();
                write();
            }
        } catch (InterruptedException never) {
            end(Ending.RESTART); // nothing interrupts this thread
        } finally {
            checks.interrupt();
            end(Ending.CLOSED);
            member.left(this, line);
            part(greeted);
        }
    }

    private boolean greet() throws InterruptedException {
        try {
            CompletableFuture.anyOf(line.ready(), ended).get(HELLO.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException late) {
            // There is no hello.
        }
        var hello = line.hello();
        if (hello.isEmpty() || ended.isDone()) {
            end(Ending.RESTART);

            return false;
        }
        shown = System.nanoTime();
        heard = shown;
        write(hello.get().put("session_id", Secret.make()).put("expires_at", lasts()));

        return true;
    }

    private static String lasts() {
        return Instant.now().plus(LASTS).toString();
    }

    /** Sends what there is, until the connection ends. */
    private void write() throws InterruptedException {
        while (!ended.isDone()) {
            var silence = SILENT.minus(Times.since(heard));
            var time = LASTS.minus(Times.since(shown));
            if (silence.isNegative()) {
                end(Ending.CLOSED);
            } else if (time.isNegative()) {
                end(Ending.SESSION_ENDED);
            } else {
                var wait = silence.compareTo(time) < 0 ? silence : time;
                var frame = unsent.poll(wait.toMillis() + 1, TimeUnit.MILLISECONDS);
                if (frame != null && !ended.isDone()) {
                    send(frame);
                }
            }
        }
    }

    /** Returns when it is sent. One that ends meanwhile is not waited for. */
    private void send(String frame) throws InterruptedException {
        try {
            CompletableFuture.anyOf(sending(frame), ended).get(SLOWEST_WRITE.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException gone) {
            end(Ending.CLOSED);
        } catch (TimeoutException slow) {
            end(Ending.BEHIND);
        }
    }

    private CompletableFuture<Void> sending(String frame) {
        var sent = new CompletableFuture<Void>();
        socket.sendText(frame, Callback.from(() -> sent.complete(null), sent::completeExceptionally));

        return sent;
    }

    /** Ends the device when its person signed out in another process. */
    private void check() {
        while (!ended.isDone()) {
            try {
                Thread.sleep(member.people.times.checkEvery());
                var ignored = member.people.sessions.find(who.key, false); // it ends its live data when it is over
            } catch (InterruptedException over) {
                return;
            } catch (StoreFailed failed) {
                // It is asked again.
            }
        }
    }

    /** Ends the connection. Only the first reason counts. It never waits. */
    void end(Ending why) {
        if (ended.complete(why)) {
            unsent.clear();
            var ignored = unsent.offer(""); // it wakes who writes
        }
    }

    /** Says why before it closes, as TradersPost does. */
    private void part(boolean reads) {
        var why = ended.join();
        try {
            if (why != Ending.CLOSED && socket.isOpen()) {
                var goodbye = frame("goodbye", null).put("reason", why.reason);
                if (why == Ending.RESTART) {
                    goodbye.put("reconnect_after_ms", 1000);
                }
                sending(Json.text(goodbye)).get(1, TimeUnit.SECONDS);
            }
            socket.close(why.code, why.reason, Callback.NOOP);
            if (!reads) {
                socket.demand(); // for the answer of the device
            }
            closed.get(2, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException late) {
            // It does not listen any more.
        } finally {
            socket.disconnect();
        }
    }

    // --- What the device asks ---

    @Override
    public void onWebSocketText(String message) {
        heard = System.nanoTime();
        var asked = Json.object(message);
        if (asked.isEmpty()) {
            end(Ending.PROTOCOL);
        } else if (!ended.isDone()) {
            if (Json.text(asked.get(), "op").equals("reauthorize")) {
                reauthorize(asked.get()); // it asks the store, and the others do not wait for that
            } else {
                line.answer(this, asked.get());
            }
        }
        socket.demand();
    }

    /** It needs the lock of the line. */
    void answer(ObjectNode asked) {
        var id = asked.get("id");
        var one = subscriptions.get(Json.text(asked, "subscription_id"));
        switch (Json.text(asked, "op")) {
            case "visibility" -> {
                // There is nothing to answer.
            }
            case "ping" -> write(frame("pong", id));
            case "subscribe" -> {
                count++;
                ask(new DeviceSubscription(this, "sub-" + count, asked));
            }
            case "unsubscribe" -> {
                if (one == null) {
                    notFound(id);
                } else {
                    line.unsubscribe(one);
                    write(frame("unsubscribed", id).put("subscription_id", one.id));
                }
            }
            case "resync" -> {
                if (one == null) {
                    notFound(id);
                } else if (one.again && Times.since(one.resynced).compareTo(RESYNC_EVERY) < 0) {
                    refuse(id, "rate_limited", "Wait 5 seconds between two of these.");
                } else {
                    // Subscribed once more, which brings a snapshot for this device alone.
                    line.unsubscribe(one);
                    one.again = true;
                    one.resynced = System.nanoTime();
                    ask(one);
                }
            }
            default -> refuse(id, "invalid_command", "This server does not know this command.");
        }
    }

    private void ask(DeviceSubscription one) {
        if (!line.ask(one)) {
            end(Ending.RESTART);
        }
    }

    private void reauthorize(ObjectNode asked) {
        Session shows = null;
        try {
            shows = devices.take(Json.text(asked, "ticket"), endpoint).orElse(null);
        } catch (StoreFailed failed) {
            member.people.log.warn("A device could not show that it is still signed in: {}", failed.getMessage());
        }
        if (shows != who) {
            refuse(asked.get("id"), "invalid_ticket", "Open a new streaming session.");

            return;
        }
        shown = System.nanoTime();
        write(frame("reauthorized", asked.get("id")).put("expires_at", lasts()));
    }

    // --- What the device gets ---

    private static ObjectNode frame(String type, JsonNode id) {
        var frame = Json.MAPPER
                .createObjectNode()
                .put("type", type)
                .put("ts", Instant.now().toString());

        return id == null ? frame : frame.set("id", id);
    }

    private void notFound(JsonNode id) {
        refuse(id, "not_found", "There is no such subscription.");
    }

    private void refuse(JsonNode id, String code, String message) {
        write(frame("error", id).put("code", code).put("message", message));
    }

    /** Gives orders and positions the next number of their account. The parts of a snapshot share one. */
    void number(ObjectNode frame) {
        if (!frame.hasNonNull("seq")) {
            return;
        }
        var context = frame.path("context");
        var key = Json.text(context, "connection_account_id") + " " + Json.text(context, "mode") + " "
                + Json.text(frame, "channel");
        var next = numbers.getOrDefault(key, 0L) + (frame.path("part").asInt() < 2 ? 1 : 0);
        numbers.put(key, next);
        frame.put("seq", next);
    }

    /** It never waits: one slow device must not hold up the others. */
    void write(ObjectNode frame) {
        if (!ended.isDone() && !unsent.offer(Json.text(frame))) {
            end(Ending.BEHIND);
        }
    }
}
