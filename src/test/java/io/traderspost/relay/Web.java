package io.traderspost.relay;

import io.traderspost.relay.internal.PublicListener;
import java.util.List;
import java.util.function.Function;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.websocket.api.Session.Listener;
import org.eclipse.jetty.websocket.server.ServerWebSocketContainer;

/** A web server on a free port of this computer, for what the tests pretend. */
final class Web implements AutoCloseable {
    /** What it answers. A null hangs up. */
    interface Answers {
        Answer answer(Request request);
    }

    final String address;
    private final Server server = new Server();

    /** @param sockets what listens to a connection that wants to be a WebSocket */
    Web(Answers answers, Function<Request, Listener> sockets) throws Exception {
        var with = new HttpConfiguration();
        with.setUriCompliance(UriCompliance.UNSAFE);
        var connector = new ServerConnector(server, new HttpConnectionFactory(with));
        connector.setHost("127.0.0.1");
        server.addConnector(connector);
        var container = ServerWebSocketContainer.ensure(server);
        server.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(org.eclipse.jetty.server.Request asked, Response response, Callback callback)
                    throws Exception {
                var body = Content.Source.asByteBuffer(asked);
                var request = new Request(
                        asked.getMethod(),
                        asked.getHttpURI().getPath(),
                        asked.getHttpURI().getQuery(),
                        asked.getHeaders()::get,
                        () -> BufferUtil.toArray(body));
                if (request.header("Upgrade").isPresent()) {
                    return container.upgrade(
                            (ignored, back, more) -> {
                                back.setExtensions(List.of());
                                back.setAcceptedSubProtocol(Devices.PROTOCOL);
                                return new PublicListener(sockets.apply(request));
                            },
                            asked,
                            response,
                            callback);
                }
                var answer = answers.answer(request);
                if (answer == null) {
                    asked.getConnectionMetaData().getConnection().getEndPoint().close();
                    callback.succeeded();
                    return true;
                }
                response.setStatus(answer.status());
                answer.headers().forEach(response.getHeaders()::put);
                response.write(true, java.nio.ByteBuffer.wrap(answer.body()), callback);
                return true;
            }
        });
        server.start();
        address = "http://127.0.0.1:" + connector.getLocalPort();
    }

    @Override
    public void close() {
        try {
            server.stop();
        } catch (Exception failed) {
            throw new IllegalStateException(failed);
        }
    }
}
