package io.traderspost.relay;

import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamSubscription;

/** A TradersPost account that is signed in, with the permissions it gave, on one or more devices. */
public interface Person {
    /** The id of the TradersPost account. */
    String accountId();

    /** The name of the TradersPost account. */
    String name();

    /** The SDK for this person, for your own calls. Do not close it. */
    TradersPostClient client();

    /**
     * Gets your own code live data, which {@link Relay.Builder#happened} is told. Call it in {@link Relay.Builder#start}, or later while your
     * own code runs.
     */
    void subscribe(StreamSubscription subscription);
}
