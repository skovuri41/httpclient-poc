package poc.server;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.EntityDetails;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.Message;
import org.apache.hc.core5.http.URIScheme;
import org.apache.hc.core5.http.impl.bootstrap.HttpAsyncServer;
import org.apache.hc.core5.http.nio.AsyncRequestConsumer;
import org.apache.hc.core5.http.nio.AsyncServerRequestHandler;
import org.apache.hc.core5.http.nio.entity.AsyncEntityProducers;
import org.apache.hc.core5.http.nio.entity.DiscardingEntityConsumer;
import org.apache.hc.core5.http.nio.support.AsyncResponseBuilder;
import org.apache.hc.core5.http.nio.support.BasicRequestConsumer;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.http.protocol.HttpCoreContext;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.http2.impl.nio.bootstrap.H2ServerBootstrap;
import org.apache.hc.core5.http2.ssl.H2ServerTlsStrategy;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.ListenerEndpoint;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.KeyStore;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static poc.TestEnv.TLS_PASSWORD;
import static poc.TestEnv.tls;

/**
 * HTTPS server that negotiates HTTP/2 or HTTP/1.1 via ALPN (built on Apache httpcore5-h2, already on the classpath).
 * The JDK's built-in HttpServer cannot speak HTTP/2, hence this second server.
 * <p>
 * Every path answers {@code protocol=<negotiated version> clientPort=<client TCP port>} after an optional
 * {@code ?ms=N} delay, so a demo can count how many TCP connections a burst of requests used.
 */
public final class H2TestServer implements AutoCloseable {

    private final HttpAsyncServer server;
    private final ScheduledExecutorService delays = Executors.newScheduledThreadPool(2);
    private final int port;

    public H2TestServer() throws Exception {
        server = H2ServerBootstrap.bootstrap()
                .setCanonicalHostName("127.0.0.1") // requests are routed by authority; default is the machine hostname
                .setVersionPolicy(HttpVersionPolicy.NEGOTIATE)
                // NOTE: httpcore5-h2 (5.3.x) rejects SETTINGS_MAX_CONCURRENT_STREAMS=0, which the JDK client sends
                // by default; App sets -Djdk.httpclient.maxstreams=100 so the two interoperate.
                .setTlsStrategy(new H2ServerTlsStrategy(serverSslContext()))
                .register("*", new AsyncServerRequestHandler<Message<HttpRequest, Void>>() {
                    @Override
                    public AsyncRequestConsumer<Message<HttpRequest, Void>> prepare(
                            HttpRequest request, EntityDetails entityDetails, HttpContext context) {
                        return new BasicRequestConsumer<>(entityDetails != null ? new DiscardingEntityConsumer<>() : null);
                    }

                    @Override
                    public void handle(Message<HttpRequest, Void> message, ResponseTrigger trigger, HttpContext context) {
                        HttpCoreContext core = HttpCoreContext.adapt(context);
                        int clientPort = ((InetSocketAddress) core.getEndpointDetails().getRemoteAddress()).getPort();
                        String body = "protocol=" + core.getProtocolVersion() + " clientPort=" + clientPort;
                        long ms = delayOf(message.getHead().getPath());
                        delays.schedule(() -> {
                            try {
                                trigger.submitResponse(AsyncResponseBuilder.create(200)
                                        .setEntity(AsyncEntityProducers.create(body, ContentType.TEXT_PLAIN))
                                        .build(), context);
                            } catch (Exception ignored) {
                                // client went away
                            }
                        }, ms, TimeUnit.MILLISECONDS);
                    }
                })
                .create();
        server.start();
        ListenerEndpoint endpoint = server.listen(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), URIScheme.HTTPS).get();
        port = ((InetSocketAddress) endpoint.getAddress()).getPort();
    }

    public URI baseUri() {
        return URI.create("https://127.0.0.1:" + port);
    }

    private static long delayOf(String path) {
        int i = path.indexOf("ms=");
        if (i < 0) return 0;
        String v = path.substring(i + 3).split("&")[0];
        return Long.parseLong(v);
    }

    static SSLContext serverSslContext() throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (var in = tls("server.p12")) {
            ks.load(in, TLS_PASSWORD);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, TLS_PASSWORD);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx;
    }

    @Override
    public void close() {
        server.close(CloseMode.IMMEDIATE);
        delays.shutdownNow();
    }
}
