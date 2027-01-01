package io.traderspost.relay;

import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamEndpoint;
import io.traderspost.stream.StreamSubscription;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * A person, as this process knows them: their sign-ins, their live data and your own code for them. It is its own lock, which is never held during
 * a call. That of a line is taken after it.
 */
final class Member implements Person {
    /** A token, and the sign-in it is of. */
    record Token(String access, Session of) {}

    final People people;
    final String key;
    private final String accountId;
    private final String name;
    private final TradersPostClient client;
    private final OwnCode own;
    private final List<Session> sessions = new ArrayList<>();
    private final Map<StreamEndpoint, Line> lines = new EnumMap<>(StreamEndpoint.class);
    /** What your own code asked for. */
    private final Map<StreamEndpoint, List<StreamSubscription>> owned = new EnumMap<>(StreamEndpoint.class);
    /** How many devices are connected here, and since when there are none. */
    private int devices;

    private long lastLeft;
    private boolean over;

    Member(People people, String key, String accountId, String name) {
        this.people = people;
        this.key = key;
        this.accountId = accountId;
        this.name = name;
        this.client = people.api.client(() -> token().access);
        this.own = new OwnCode(this);
    }

    @Override
    public String accountId() {
        return accountId;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public TradersPostClient client() {
        return client;
    }

    // --- Its sign-ins ---

    synchronized void add(Session who) {
        sessions.add(who);
        if (people.with.alwaysOn) {
            own.need();
        }
    }

    /** It says whether nobody is left. */
    synchronized boolean remove(Session who) {
        sessions.remove(who);

        return sessions.isEmpty();
    }

    /** A token of any sign-in of the person that is not over. */
    Token token() {
        List<Session> all;
        synchronized (this) {
            all = List.copyOf(sessions);
        }
        var last = Refused.signInEnded();
        for (var who : all) {
            if (who.ended()) {
                people.sessions.drop(who);
                continue;
            }
            try {
                return new Token(who.accessToken(), who);
            } catch (Refused no) {
                last = no;
                if (no.status() == 401) {
                    people.sessions.drop(who);
                }
            }
        }
        throw last;
    }

    /** Puts a sign-in behind the others, so that another one is used first. */
    synchronized void last(Session who) {
        if (sessions.remove(who)) {
            sessions.add(who);
        }
    }

    /** Ends everything for the person in this process. */
    void end(Ending why) {
        synchronized (this) {
            over = true;
            for (var line : lines.values()) {
                line.disconnect(why, null);
                line.stop();
            }
            lines.clear();
        }
        own.look();
    }

    synchronized boolean over() {
        return over;
    }

    /** Disconnects the devices of one sign-in. */
    synchronized void disconnect(Ending why, Session of) {
        lines.values().forEach(line -> line.disconnect(why, of));
    }

    // --- Its live data ---

    /** Connects a device, and gives the line it is on, or null when its sign-in has ended since it asked. */
    synchronized Line arrived(Device device, StreamEndpoint endpoint) {
        if (over || !sessions.contains(device.who)) {
            return null;
        }
        devices++;
        own.need();
        var line = line(endpoint);
        line.join(device);

        return line;
    }

    /** What nobody needs any more ends a little later. */
    void left(Device device, Line line) {
        synchronized (this) {
            line.leave(device);
            devices--;
            lastLeft = System.nanoTime();
        }
        Thread.ofVirtual().name("traderspost-relay-linger").start(() -> {
            try {
                Thread.sleep(people.times.linger().plusMillis(1));
            } catch (InterruptedException never) {
                Thread.currentThread().interrupt();
            }
            settle();
            own.look();
        });
    }

    /** Whether your own code should run for the person. */
    synchronized boolean wanted() {
        return !over
                && (people.with.alwaysOn || devices > 0 || Times.since(lastLeft).compareTo(people.times.linger()) < 0);
    }

    /** Ends the connections to TradersPost that nobody needs. */
    private synchronized void settle() {
        lines.entrySet().removeIf(one -> {
            var unused = !owned.containsKey(one.getKey()) && one.getValue().unused(people.times.linger());
            if (unused) {
                one.getValue().stop();
            }

            return unused;
        });
    }

    private Line line(StreamEndpoint endpoint) {
        return lines.computeIfAbsent(endpoint, ignored -> new Line(this, endpoint));
    }

    // --- What your own code asked for ---

    @Override
    public synchronized void subscribe(StreamSubscription subscription) {
        if (over || !own.runs()) {
            people.log.warn(
                    "Nothing was subscribed: your own code does not run for this person here. Subscribe in start.");

            return;
        }
        var endpoint = subscription.getEndpoint();
        owned.computeIfAbsent(endpoint, ignored -> new ArrayList<>()).add(subscription);
        // A new line asks for all that is owned when it connects.
        line(endpoint).subscribe(subscription);
    }

    synchronized List<StreamSubscription> owned(StreamEndpoint endpoint) {
        return List.copyOf(owned.getOrDefault(endpoint, List.of()));
    }

    OwnCode own() {
        return own;
    }

    void ownCodeEnded() {
        synchronized (this) {
            lines.forEach((endpoint, line) -> line.unsubscribe(owned.getOrDefault(endpoint, List.of())));
            owned.clear();
        }
        settle();
    }
}
