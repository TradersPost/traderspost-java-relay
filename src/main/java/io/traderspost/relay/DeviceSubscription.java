package io.traderspost.relay;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.stream.StreamSubscription;

/** What a device subscribed to. It changes under the lock of the line only. */
final class DeviceSubscription {
    final Device device;
    /** What the device calls it. */
    final String id;
    /** What the device asked for. */
    final ObjectNode command;
    /** The name that the SDK knows it by, and what it was told to subscribe to. A resync gives it others, as do the ids below. */
    String name = "";

    StreamSubscription standIn;
    /** The id of the command that the SDK sent for it, and the id that TradersPost gave it. */
    String sent = "";

    String known = "";
    /** Whether it was subscribed once more for a resync, and when. */
    boolean again;

    long resynced;

    DeviceSubscription(Device device, String id, ObjectNode command) {
        this.device = device;
        this.id = id;
        this.command = command;
    }

    /** The id of the command of the device, or null. */
    JsonNode asked() {
        return command.get("id");
    }
}
