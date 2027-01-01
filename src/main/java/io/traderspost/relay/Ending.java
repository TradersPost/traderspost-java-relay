package io.traderspost.relay;

/** Why a device is disconnected, as the stream of TradersPost says it. */
enum Ending {
    CLOSED(1000, ""),
    PROTOCOL(4400, "protocol_error"),
    SESSION_ENDED(4401, "session_expired"),
    REMOVED(4403, "access_removed"),
    IDLE(4410, "idle"),
    RESTART(4503, "going_away"),
    BEHIND(4509, "slow_consumer");

    final int code;
    final String reason;

    Ending(int code, String reason) {
        this.code = code;
        this.reason = reason;
    }
}
