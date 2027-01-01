package example;

import io.traderspost.Scope;
import io.traderspost.relay.Allow;
import io.traderspost.relay.Relay;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSubscription;

/** The server of an app: the app signs in and reads through it, and it hears what happens to the orders. */
public final class Server {
    private Server() {}

    /** Start it with {@code mvn install} and {@code mvn -f example compile exec:java}. */
    public static void main(String[] args) {
        var relay = Relay.builder()
                .name("Example app")
                .address("http://localhost:8010")
                .clientAddresses("http://localhost/")
                .allow(new Allow("GET", "/v1/(account|connections|connection-accounts)"))
                .allow(new Allow("POST", "/v1/streaming/sessions"))
                .scopes(Scope.READ_ACCOUNT, Scope.READ_TRADING, Scope.STREAM_TRADING)
                // Your own code. It runs while the app is open, or with alwaysOn for as long as somebody is signed in.
                .start(who -> who.subscribe(StreamSubscription.orders()))
                .happened((who, event) -> {
                    if (event instanceof StreamEvent.OrderUpdate order) {
                        System.out.println("An order of " + who.name() + ": " + order.getEvent());
                    }
                })
                .build();
        relay.listen("127.0.0.1", 8010);
        Runtime.getRuntime().addShutdownHook(new Thread(relay::close));
    }
}
