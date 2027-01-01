package io.traderspost.relay;

import io.traderspost.stream.StreamSubscription;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/** What the tests have in common: a TradersPost that is pretended, and the processes of the app. */
abstract class RelayTest {
    /** A clock that can be put ahead. */
    static final class Ahead extends Clock {
        volatile Duration by = Duration.ZERO;

        @Override
        public Instant instant() {
            return Instant.now().plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }

    FakeTradersPost fake;
    final Ahead clock = new Ahead();
    /** What your own code heard. */
    final List<String> heard = new CopyOnWriteArrayList<>();

    private final List<App> apps = new ArrayList<>();

    @BeforeEach
    void pretend() throws Exception {
        fake = new FakeTradersPost();
    }

    @AfterEach
    void stop() {
        apps.forEach(App::close);
        fake.close();
    }

    Relay.Builder with() {
        return App.with(fake);
    }

    App app() {
        return app(with());
    }

    App app(Relay.Builder with) {
        return app(with, times(30_000, 60_000, 15_000, 60_000));
    }

    App app(Relay.Builder with, Times times) {
        var app = new App(fake, with, times);
        apps.add(app);

        return app;
    }

    Times times(int linger, int claimLasts, int claimEvery, int checkEvery) {
        return new Times(
                clock,
                Duration.ofMillis(linger),
                Duration.ofMillis(claimLasts),
                Duration.ofMillis(claimEvery),
                Duration.ofMillis(checkEvery));
    }

    /** With code of its own, which hears orders and prices. */
    Relay.Builder withOwnCode() {
        return with().start(who -> {
                    who.subscribe(StreamSubscription.orders());
                    who.subscribe(StreamSubscription.quotes("AAPL"));
                })
                .happened((who, event) -> heard.add(event.getType().getValue()));
    }

    static String order(String type, String more, String... subscriptions) {
        return "{\"type\": \"" + type + "\", \"subscriptions\": [\"" + String.join("\", \"", subscriptions) + "\"]"
                + more
                + ", \"context\": {\"connection_account_id\": \"a\", \"mode\": \"paper\"}, \"channel\": \"orders\","
                + " \"event\": \"filled\", \"seq\": 70, \"data\": {}}";
    }
}
