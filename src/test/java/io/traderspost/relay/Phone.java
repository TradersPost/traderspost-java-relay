package io.traderspost.relay;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.http.WebSocket;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assertions;

/** The live connection of a device. It reads only what the test asks for. */
final class Phone implements WebSocket.Listener {
    private final LinkedBlockingQueue<String> got = new LinkedBlockingQueue<>();
    private final StringBuilder text = new StringBuilder();
    WebSocket socket;

    @Override
    public void onOpen(WebSocket opened) {
        // Nothing is read yet.
    }

    @Override
    public CompletionStage<?> onText(WebSocket from, CharSequence data, boolean last) {
        text.append(data);
        if (last) {
            got.add(text.toString());
            text.setLength(0);
        } else {
            from.request(1);
        }

        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket from, int code, String reason) {
        got.add("closed " + code);

        return null;
    }

    @Override
    public void onError(WebSocket from, Throwable error) {
        got.add("failed " + error);
    }

    String text() throws InterruptedException {
        socket.request(1);
        var message = got.poll(5, TimeUnit.SECONDS);
        Assertions.assertNotNull(message, "The device got no message");

        return message;
    }

    JsonNode next() throws Exception {
        return Json.MAPPER.readTree(text());
    }

    void ask(String command) {
        socket.sendText(command, true).join();
    }

    /** Subscribes, and gives the id. {@code more} is such as {@code , "symbols": ["AAPL"]}. */
    String subscribe(String channel, String more) throws Exception {
        ask("{\"op\": \"subscribe\", \"id\": \"mine\", \"channels\": [\"" + channel + "\"]" + more + "}");
        var answer = next();
        Assertions.assertEquals("subscribed", Json.text(answer, "type"));
        Assertions.assertEquals("mine", Json.text(answer, "id"));

        return Json.text(answer, "subscription_id");
    }

    /** Reads until the end, and says with which code. */
    int closed() throws InterruptedException {
        while (true) {
            var message = text();
            if (message.startsWith("closed ")) {
                return Integer.parseInt(message.substring("closed ".length()));
            }
        }
    }

    void close() {
        socket.sendClose(1000, "").join();
    }
}
