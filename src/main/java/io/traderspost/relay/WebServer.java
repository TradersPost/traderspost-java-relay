package io.traderspost.relay;

import com.sun.management.UnixOperatingSystemMXBean;
import io.traderspost.relay.internal.PublicListener;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.Executors;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.NetworkConnectionLimit;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.GracefulHandler;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.eclipse.jetty.websocket.server.ServerWebSocketContainer;

/** Jetty, which is all of it that the rest of this package sees. Each call has a virtual thread. */
final class WebServer {
    private static final Duration SILENT = Duration.ofSeconds(60);
    private static final int LARGEST_COMMAND = 1 << 15;

    private final Relay relay;
    private final Server server;
    private final ServerConnector connector;
    private final ServerWebSocketContainer sockets;

    WebServer(Relay relay, String host, int port) {
        this.relay = relay;
        var threads = new QueuedThreadPool();
        threads.setName("traderspost-relay-web");
        threads.setVirtualThreadsExecutor(Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("traderspost-relay-call").factory()));
        server = new Server(threads);
        var with = new HttpConfiguration();
        with.setSendServerVersion(false);
        // A call is judged by its path as it came, see Calls. Jetty would refuse some, and tidy up others.
        with.setUriCompliance(UriCompliance.UNSAFE);
        connector = new ServerConnector(server, new HttpConnectionFactory(with));
        connector.setHost(host);
        connector.setPort(port);
        connector.setIdleTimeout(SILENT.toMillis());
        server.addConnector(connector);
        mostConnections().ifPresent(most -> server.addBean(new NetworkConnectionLimit(most, connector)));
        sockets = ServerWebSocketContainer.ensure(server);
        sockets.setIdleTimeout(Duration.ZERO); // a device has its own
        sockets.setMaxTextMessageSize(LARGEST_COMMAND);
        sockets.setMaxFrameSize(LARGEST_COMMAND);
        server.setHandler(new GracefulHandler(new Answering()));
    }

    /**
     * Each connection is an open file, and the system allows a process only so many. Without some for TradersPost and the database nobody would be
     * served any more, so the devices get three quarters of them, and those who come then wait.
     */
    private static OptionalInt mostConnections() {
        return ManagementFactory.getOperatingSystemMXBean() instanceof UnixOperatingSystemMXBean system
                        && system.getMaxFileDescriptorCount() > 0
                ? OptionalInt.of((int) Math.min(Integer.MAX_VALUE, system.getMaxFileDescriptorCount() / 4 * 3))
                : OptionalInt.empty();
    }

    InetSocketAddress start() {
        try {
            server.start();
        } catch (Exception failed) {
            stop(Duration.ZERO);
            throw new IllegalStateException(
                    "This server cannot listen on " + connector.getHost() + ":" + connector.getPort() + ": "
                            + failed.getMessage(),
                    failed);
        }

        return new InetSocketAddress(connector.getHost(), connector.getLocalPort());
    }

    /** From now on nobody can connect. Who is connected stays. */
    void close() {
        connector.close();
    }

    /** The calls that are under way get their answer first. */
    void stop(Duration longest) {
        try {
            server.setStopTimeout(longest.toMillis());
            server.stop();
        } catch (Exception failed) {
            relay.log.error("The server did not stop well", failed);
        }
    }

    private final class Answering extends Handler.Abstract {
        @Override
        public boolean handle(org.eclipse.jetty.server.Request asked, Response response, Callback callback) {
            var uri = asked.getHttpURI();
            var headers = asked.getHeaders();
            var request = new Request(asked.getMethod(), uri.getPath(), uri.getQuery(), headers::get, body(asked));
            if (request.method().equals("GET")
                    && request.path().startsWith("/stream/")
                    && headers.contains(HttpHeader.UPGRADE, "websocket")) {
                var answer = relay.guard(() -> {
                    connect(request, asked, response, callback);

                    return null;
                });
                if (answer != null) {
                    write(answer, response, callback);
                }
            } else {
                write(relay.answer(request), response, callback);
            }

            return true;
        }

        private void connect(
                Request request, org.eclipse.jetty.server.Request asked, Response response, Callback callback) {
            var protocols = asked.getHeaders().getCSV("Sec-WebSocket-Protocol", false);
            var device = relay.devices.connect(request, protocols);
            var upgraded = sockets.upgrade(
                    (with, back, ignored) -> {
                        back.setExtensions(List.of());
                        if (protocols.contains(Devices.PROTOCOL)) {
                            back.setAcceptedSubProtocol(Devices.PROTOCOL);
                        }

                        return new PublicListener(device);
                    },
                    asked,
                    response,
                    callback);
            if (!upgraded) {
                throw new Refused(400, "invalid_request", "This is not a WebSocket.");
            }
        }

        private static java.util.function.Supplier<byte[]> body(org.eclipse.jetty.server.Request asked) {
            return new java.util.function.Supplier<>() {
                private byte[] read;

                @Override
                public byte[] get() {
                    try {
                        read = read == null
                                ? Content.Source.asInputStream(asked).readNBytes(Request.LARGEST + 1)
                                : read;
                    } catch (IOException gone) {
                        throw new Refused(400, "invalid_request", "This cannot be read.");
                    }
                    if (read.length > Request.LARGEST) {
                        throw new Refused(413, "too_large", "A call can have 1 MiB at most.");
                    }

                    return read;
                }
            };
        }

        private static void write(Answer answer, Response response, Callback callback) {
            response.setStatus(answer.status());
            answer.headers().forEach(response.getHeaders()::put);
            response.write(true, java.nio.ByteBuffer.wrap(answer.body()), callback);
        }
    }
}
