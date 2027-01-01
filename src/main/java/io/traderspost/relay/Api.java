package io.traderspost.relay;

import io.traderspost.OAuth;
import io.traderspost.TradersPostClient;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** The way to TradersPost. Nothing is sent twice. */
final class Api {
    final String address;
    final HttpClient http;

    Api(String address, HttpClient http) {
        this.address = withoutSlash(address);
        this.http = http == null ? once() : http;
    }

    static String withoutSlash(String address) {
        return address.replaceAll("/+$", "");
    }

    /**
     * An HTTP client that sends a call once. By itself Java sends a GET again when a connection that it kept turns out to be closed, and this
     * limit, which is for the whole process, is the only way to stop it. In HTTP/2 the server can ask for a call again.
     */
    static HttpClient once() {
        var limit = "jdk.httpclient.redirects.retrylimit";
        if (System.getProperty(limit) == null) {
            System.setProperty(limit, "1");
        }

        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Times.CALL)
                .executor(Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("traderspost-relay-http").factory()))
                .build();
    }

    TradersPostClient client(Supplier<String> token) {
        return TradersPostClient.builder()
                .baseUrl(address)
                .httpClient(http)
                .timeout(Times.CALL)
                .tokenProvider(token)
                .build();
    }

    /** For a server that TradersPost does not know yet. */
    OAuth oauth() {
        return OAuth.builder()
                .baseUrl(address)
                .httpClient(http)
                .timeout(Times.CALL)
                .build();
    }

    OAuth oauth(Registered app) {
        return OAuth.builder()
                .baseUrl(address)
                .httpClient(http)
                .timeout(Times.CALL)
                .clientId(app.clientId())
                .authorizationEndpoint(app.authorize())
                .tokenEndpoint(app.token())
                .revocationEndpoint(app.revoke())
                .build();
    }

    /** Sends a call, once. It is never repeated: an order without an answer may have reached the broker. */
    HttpResponse<byte[]> send(String method, String target, Map<String, String> headers, byte[] body) {
        HttpRequest request;
        try {
            var builder = HttpRequest.newBuilder(URI.create(address + target))
                    .method(method, body.length == 0 ? BodyPublishers.noBody() : BodyPublishers.ofByteArray(body));
            headers.forEach(builder::header);
            request = builder.build();
        } catch (IllegalArgumentException unreadable) {
            throw new Refused(400, "invalid_request", "This cannot be read.");
        }
        // The timeout of a request ends when the headers are there. This one is for the whole answer.
        var sending = http.sendAsync(request, BodyHandlers.ofByteArray());
        try {
            return sending.get(Times.CALL.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException failed) {
            sending.cancel(true);
            throw noAnswer();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw noAnswer();
        }
    }

    private static Refused noAnswer() {
        return new Refused(
                504, "no_answer", "TradersPost did not answer. The call may have arrived: look before you repeat it.");
    }
}
