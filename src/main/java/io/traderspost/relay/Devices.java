package io.traderspost.relay;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.stream.StreamEndpoint;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Where the devices of people connect for live data. To them it looks like the stream of TradersPost. */
final class Devices {
    static final String PROTOCOL = "traderspost.v1";
    private static final String TICKET = "ticket.";
    /** A ticket opens one connection, soon after it was given. */
    private static final Duration TICKET_LASTS = Duration.ofMinutes(1);

    private record Ticket(String session, String endpoint) {}

    private final People people;
    private final String address;

    Devices(People people, String address) {
        this.people = people;
        this.address = "ws" + Api.withoutSlash(address).substring("http".length());
    }

    /**
     * Answers the call that opens the live data. It went to TradersPost with the token of the device, so somebody who lost access gets no further.
     * Here the addresses and the tickets of TradersPost are replaced by those of this server. A ticket is in the store, as the connection can go to
     * another process than the question.
     */
    Answer session(Session who, byte[] content) {
        var body = Json.object(content).orElseThrow(Relay::notDone);
        if (!(body.get("endpoints") instanceof ObjectNode endpoints)) {
            throw Relay.notDone();
        }
        var ends = people.times.in(TICKET_LASTS);
        for (var one : endpoints.properties()) {
            if (!(one.getValue() instanceof ObjectNode endpoint)) {
                throw Relay.notDone(); // never passed on as it is: there can be a ticket of TradersPost in it
            }
            var secret = Secret.make();
            people.vault.save("ticket/" + Secret.hash(secret), new Ticket(who.key, one.getKey()), ends);
            endpoint.put("url", address + "/stream/" + one.getKey());
            endpoint.put("ticket", secret);
            endpoint.put("expires_at", ends.toString());
        }

        return Answer.json(201, body).with("Cache-Control", "no-store");
    }

    /** The sign-in of a ticket, once, or nothing when it is not for this endpoint or too old, or the person signed out. */
    Optional<Session> take(String ticket, StreamEndpoint endpoint) {
        return people.vault
                .take("ticket/" + Secret.hash(ticket), Ticket.class)
                .filter(one -> one.endpoint.equals(endpoint.getName()))
                .flatMap(one -> people.sessions.find(one.session, true));
    }

    /** A device that may connect. A browser can send the ticket only as a protocol, and others send a header. It is not a cookie, so any page may ask. */
    Device connect(Request request, List<String> protocols) {
        var name = request.path().substring("/stream/".length());
        var endpoint = Arrays.stream(StreamEndpoint.values())
                .filter(one -> one.getName().equals(name))
                .findFirst()
                .orElseThrow(Relay::nothingHere);
        var header = request.header("Authorization").orElse("");
        var ticket = protocols.stream()
                .filter(one -> one.startsWith(TICKET))
                .map(one -> one.substring(TICKET.length()))
                .findFirst()
                .orElse(header.substring(header.indexOf(' ') + 1));
        var who = take(ticket, endpoint)
                .orElseThrow(() -> new Refused(401, "unauthorized", "Open a new streaming session."));

        return new Device(who, people.joined(who), endpoint, this);
    }
}
