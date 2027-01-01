package io.traderspost.relay;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostStreamException;
import io.traderspost.stream.StreamEndpoint;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import io.traderspost.stream.WebSocketConnector;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import org.slf4j.Logger;

/**
 * One connection to TradersPost, for one kind of data of one person.
 *
 * <p>All of their devices on this process and your own code share it. What a device subscribes to stays its own, so TradersPost sends each its own
 * snapshot. Your own code gets the events of the SDK. The devices get the frames as they came, see {@link Tap}.
 *
 * <p>It is its own lock, which is never held while something waits.
 */
final class Line {
    private static final Duration LONGEST_WAIT = Duration.ofSeconds(30);
    /** What the SDK is told to subscribe to for a device. {@link Tap} puts what the device asked for in its place. */
    private static final String STAND_IN = "traderspost-relay-";

    private static final Pattern STANDS_IN = Pattern.compile("\"(" + STAND_IN + "[a-z0-9]+)\"");

    private final Member member;
    private final StreamEndpoint endpoint;
    private final TradersPostClient client;
    private final Logger log;
    private final Thread thread;
    private volatile boolean stopped;
    /** The sign-in whose token this connection was opened with. */
    private volatile Session using;

    private StreamSession stream;
    /** What TradersPost said when it greeted this server, or null while there is no connection. */
    private ObjectNode hello;
    /** Done when there is a hello. */
    private CompletableFuture<Void> ready = new CompletableFuture<>();

    private final Set<Device> devices = new HashSet<>();
    private long lastLeft;
    private int count;
    /** The subscriptions of devices: by their stand-in, by the id of the command that the SDK sent, and by the id that TradersPost gave them. */
    private final Map<String, DeviceSubscription> asked = new HashMap<>();

    private final Map<String, DeviceSubscription> sent = new HashMap<>();
    private final Map<String, DeviceSubscription> known = new HashMap<>();
    /** Those of your own code, by the id of the command and by the id that TradersPost gave them. */
    private final Set<String> ownSent = new HashSet<>();

    private final Set<String> ownKnown = new HashSet<>();

    Line(Member member, StreamEndpoint endpoint) {
        this.member = member;
        this.endpoint = endpoint;
        this.log = member.people.log;
        this.client = member.people.api.client(() -> {
            var token = member.token();
            using = token.of();

            return token.access();
        });
        this.thread = member.people.work("line", this::run);
    }

    void stop() {
        stopped = true;
        thread.interrupt();
    }

    /** Keeps the connection. The SDK connects again by itself, and this does when the SDK gives up, such as when the sign-in it used is over. */
    private void run() {
        for (var failures = 0; !stopped; failures++) {
            var started = System.nanoTime();
            listen();
            disconnect(Ending.RESTART, null);
            failures = Times.since(started).compareTo(LONGEST_WAIT) > 0 ? 0 : failures;
            try {
                if (!stopped) {
                    Thread.sleep(Duration.ofSeconds(Math.min(LONGEST_WAIT.toSeconds(), 1L << Math.min(failures, 5))));
                }
            } catch (InterruptedException interrupted) {
                // it was stopped
            }
        }
        disconnect(Ending.REMOVED, null);
    }

    private void listen() {
        try (var open = open()) {
            for (var event = open.next(); event != null; event = open.next()) {
                take(event);
            }
        } catch (InterruptedException interrupted) {
            // It was stopped, and this thread has still to close things.
        } catch (TradersPostException failed) {
            log.warn("The {} connection to TradersPost ended: {}", endpoint.getName(), failed.getMessage());
            another(failed);
        } catch (RuntimeException fault) {
            log.error("The {} connection to TradersPost ended", endpoint.getName(), fault);
        } finally {
            synchronized (this) {
                stream = null;
            }
        }
    }

    private StreamSession open() {
        synchronized (member) { // so that what your own code subscribes to now is neither missed nor asked for twice
            synchronized (this) {
                forgetAll();
                // The SDK wants a subscription to open a stream, and ends it when the last one was refused. A device
                // first connects and then
                // subscribes, so there is one that is never sent.
                var opening = client.stream()
                        .connector(new Tap(WebSocketConnector.jdk(member.people.api.http), this))
                        .subscribe(standIn(STAND_IN + "nobody"));
                member.owned(endpoint).forEach(opening::subscribe);
                stream = opening.open();

                return stream;
            }
        }
    }

    private StreamSubscription standIn(String name) {
        return switch (endpoint) {
            case MARKET -> StreamSubscription.quotes(name);
            case TRADING -> StreamSubscription.orders().events(name);
            case EVENTS -> StreamSubscription.appEvents(name);
        };
    }

    /** Moves on to another device of the person when TradersPost does not take the sign-in of this one any more. */
    private void another(TradersPostException failed) {
        var who = using;
        if (who != null && failed instanceof TradersPostAuthenticationException) {
            member.people.sessions.forget(who);
        } else if (who != null
                && failed instanceof TradersPostStreamException end
                && end.getCloseCode() == Ending.REMOVED.code) {
            member.last(who);
        }
    }

    // --- For your own code ---

    synchronized void subscribe(StreamSubscription one) {
        try {
            // Without a stream it is asked for when there is one.
            if (stream != null) {
                stream.subscribe(one);
            }
        } catch (IllegalStateException ended) {
            // The stream has just ended, and the next one asks for it.
        }
    }

    synchronized void unsubscribe(Collection<StreamSubscription> all) {
        if (stream != null) {
            all.forEach(stream::unsubscribe);
        }
        ownSent.clear();
        ownKnown.clear();
    }

    private void take(StreamEvent event) {
        switch (event) {
            case StreamEvent.Reconnecting again -> {
                log.warn(
                        "The {} connection to TradersPost was lost, and is made again: {}",
                        endpoint.getName(),
                        again.getReason());
                // The devices would think that they are connected, with prices that are old. They connect again, and
                // get a snapshot.
                disconnect(again.getCode() == Ending.IDLE.code ? Ending.IDLE : Ending.RESTART, null);
            }
            case StreamEvent.DataMessage message -> {
                if (isOwn(message.getSubscriptions(), message instanceof StreamEvent.AccessChanged)) {
                    member.own().hear(message);
                }
            }
            case StreamEvent.Unknown message -> {
                if (message.getSubscriptions() != null && isOwn(message.getSubscriptions(), false)) {
                    member.own().hear(message);
                }
            }
            default -> {
                // Tap has seen it.
            }
        }
    }

    private synchronized boolean isOwn(List<String> ids, boolean forAll) {
        return forAll ? !ownKnown.isEmpty() : ids.stream().anyMatch(ownKnown::contains);
    }

    // --- For the devices ---

    synchronized void join(Device device) {
        devices.add(device);
    }

    /** Done when a device can be greeted. */
    synchronized CompletableFuture<Void> ready() {
        return ready;
    }

    /** What TradersPost said when it greeted this server, or nothing when the connection was lost again. */
    synchronized Optional<ObjectNode> hello() {
        return Optional.ofNullable(hello).map(Json::copy);
    }

    synchronized void leave(Device device) {
        devices.remove(device);
        List.copyOf(device.subscriptions.values()).forEach(this::unsubscribe);
        lastLeft = System.nanoTime();
    }

    /** Does what a device asks. */
    synchronized void answer(Device device, ObjectNode asked) {
        device.answer(asked);
    }

    synchronized boolean unused(Duration linger) {
        return devices.isEmpty() && Times.since(lastLeft).compareTo(linger) >= 0;
    }

    /** Disconnects the devices of one sign-in, or all of them as the connection was lost. */
    synchronized void disconnect(Ending why, Session of) {
        for (var device : devices) {
            if (of == null || device.who == of) {
                device.end(why);
            }
        }
        if (of == null) {
            forgetAll();
        }
    }

    /** What TradersPost called them ends with the connection. */
    private void forgetAll() {
        List.of(asked, sent, known).forEach(Map::clear);
        ownSent.clear();
        ownKnown.clear();
        hello = null;
        ready = ready.isDone() ? new CompletableFuture<>() : ready;
    }

    /** Subscribes for a device, or once more for a resync. It says false when the connection was lost. */
    synchronized boolean ask(DeviceSubscription one) {
        if (stream == null || hello == null) {
            return false;
        }
        count++;
        one.name = STAND_IN + count;
        one.standIn = standIn(one.name);
        one.sent = "";
        one.known = "";
        asked.put(one.name, one);
        one.device.subscriptions.put(one.id, one);
        try {
            stream.subscribe(one.standIn);
        } catch (IllegalStateException ended) {
            return false;
        }

        return true;
    }

    synchronized void unsubscribe(DeviceSubscription one) {
        if (stream != null) {
            stream.unsubscribe(one.standIn);
        }
        forget(one);
    }

    private void forget(DeviceSubscription one) {
        asked.remove(one.name);
        sent.remove(one.sent);
        known.remove(one.known);
        one.device.subscriptions.remove(one.id);
    }

    /** What is sent to TradersPost in place of a command of the SDK, or nothing. */
    synchronized Optional<String> command(String text) {
        var found = STANDS_IN.matcher(text);
        if (!found.find()) {
            Json.object(text)
                    .filter(command -> Json.text(command, "op").equals("subscribe"))
                    .ifPresent(command -> ownSent.add(Json.text(command, "id")));

            return Optional.of(text);
        }
        var one = asked.get(found.group(1));
        if (one == null) {
            return Optional.empty();
        }
        one.sent = Json.object(text).map(command -> Json.text(command, "id")).orElseThrow();
        sent.put(one.sent, one);

        return Optional.of(Json.text(Json.copy(one.command).put("id", one.sent)));
    }

    /** Gives a frame of TradersPost to the devices it is for. */
    synchronized void heard(String text) {
        var read = Json.object(text);
        if (read.isEmpty()) {
            return;
        }
        var frame = read.get();
        switch (Json.text(frame, "type")) {
            case "hello" -> {
                hello = frame;
                ready.complete(null);
            }
            case "subscribed" -> subscribed(frame);
            case "error" -> refused(frame);
            case "unsubscribed" -> unsubscribed(frame);
            case "pong", "reauthorized", "goodbye" -> {
                // They are for the SDK.
            }
            case "access.changed" -> devices.forEach(device -> device.write(frame));
            default -> event(frame);
        }
    }

    private void subscribed(ObjectNode frame) {
        var id = Json.text(frame, "subscription_id");
        if (ownSent.remove(Json.text(frame, "id"))) {
            ownKnown.add(id);

            return;
        }
        var one = sent.get(Json.text(frame, "id"));
        if (one == null) {
            return;
        }
        one.known = id;
        known.put(id, one);
        // After a resync the device has its answer from the first time.
        if (!one.again) {
            one.device.write(answering(frame, one).put("subscription_id", one.id));
        }
    }

    private void refused(ObjectNode frame) {
        var one = sent.get(Json.text(frame, "id"));
        if (one == null) {
            log.warn("TradersPost refused something: {}", Json.text(frame, "message"));

            return;
        }
        unsubscribe(one);
        one.device.write(answering(frame, one));
    }

    private static ObjectNode answering(ObjectNode frame, DeviceSubscription one) {
        if (one.asked() == null) {
            frame.remove("id");
        } else {
            frame.set("id", one.asked());
        }

        return frame;
    }

    /** Only one that ended by itself is news: the others were asked for, and are answered already. */
    private void unsubscribed(ObjectNode frame) {
        var one = known.get(Json.text(frame, "subscription_id"));
        if (one != null) {
            forget(one);
            frame.remove("id");
            one.device.write(frame.put("subscription_id", one.id));
        }
    }

    private void event(ObjectNode frame) {
        var theirs = new HashMap<Device, List<String>>();
        for (var id : frame.path("subscriptions")) {
            var one = known.get(id.asText());
            if (one != null) {
                theirs.computeIfAbsent(one.device, ignored -> new ArrayList<>()).add(one.id);
                if (one.again && Json.text(frame, "type").equals("snapshot")) {
                    frame.put("reason", "client_requested");
                }
            }
        }
        theirs.forEach((device, ids) -> {
            var mine = Json.copy(frame);
            var list = mine.putArray("subscriptions");
            ids.forEach(list::add);
            device.number(mine);
            device.write(mine);
        });
    }
}
