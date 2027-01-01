package io.traderspost.relay;

/** This server, as an app that TradersPost knows. Tokens are only renewed by the app they were given to. */
record Registered(String clientId, String issuer, String authorize, String token, String revoke) {}
