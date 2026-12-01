package poc.apache;

import org.apache.hc.client5.http.HttpHostConnectException;
import org.apache.hc.client5.http.HttpResponseException;
import org.apache.hc.client5.http.async.methods.SimpleHttpRequest;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.cookie.BasicCookieStore;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.impl.DefaultHttpRequestRetryStrategy;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.classic.BasicHttpClientResponseHandler;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpRequestInterceptor;
import org.apache.hc.core5.http.HttpResponseInterceptor;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import poc.ClientDemos;
import poc.Out;
import poc.server.LocalTestServer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

/**
 * Every scenario implemented with Apache HttpClient 5.x.
 * Uses the "classic" (blocking) API for most scenarios and the async API where concurrency matters.
 */
public final class ApacheDemos implements ClientDemos {

    private final URI base;
    private final int port;

    public ApacheDemos(URI base) {
        this.base = base;
        this.port = base.getPort();
    }

    @Override
    public String name() {
        return "Apache HttpClient 5";
    }

    private URI u(String path) {
        return base.resolve(path);
    }

    // 1 ------------------------------------------------------------------------------------------
    @Override
    public void simpleGet() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            // A response handler guarantees the connection is released back to the pool.
            String result = client.execute(new HttpGet(u("/hello")), response ->
                    "status=" + response.getCode() + " version=" + response.getVersion()
                            + " body=" + EntityUtils.toString(response.getEntity()));
            Out.info("%s", result);
            Out.info("note: classic API is HTTP/1.1 only; HTTP/2 requires the async client");
        }
    }

    // 2 ------------------------------------------------------------------------------------------
    @Override
    public void postJson() throws Exception {
        String json = """
                {"name":"widget","qty":3}""";
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpPost post = new HttpPost(u("/echo"));
            post.setEntity(new StringEntity(json, ContentType.APPLICATION_JSON));
            String result = client.execute(post, r -> "status=" + r.getCode() + " " + EntityUtils.toString(r.getEntity()));
            Out.info("%s", result);
        }
    }

    // 3 ------------------------------------------------------------------------------------------
    @Override
    public void asyncConcurrent() throws Exception {
        try (CloseableHttpAsyncClient client = HttpAsyncClients.custom()
                .setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(20).setMaxConnTotal(50).build())
                .build()) {
            client.start(); // async client must be started explicitly
            long t0 = System.nanoTime();
            List<CompletableFuture<SimpleHttpResponse>> futures = IntStream.range(0, 10)
                    .mapToObj(i -> SimpleRequestBuilder.get(u("/slow?ms=300&id=" + i)).build())
                    .map(req -> execute(client, req))
                    .toList();
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
            long ms = (System.nanoTime() - t0) / 1_000_000;
            Out.info("10 x 300ms requests completed in %d ms (sequential would be ~3000 ms)", ms);
            Out.info("first result: %s", futures.getFirst().join().getBodyText());
            Out.info("note: execute() returns Future + FutureCallback; CompletableFuture needs a small adapter");
        }
    }

    /** Adapter: Apache's FutureCallback -> CompletableFuture. */
    static CompletableFuture<SimpleHttpResponse> execute(CloseableHttpAsyncClient client, SimpleHttpRequest request) {
        CompletableFuture<SimpleHttpResponse> cf = new CompletableFuture<>();
        client.execute(request, new FutureCallback<>() {
            @Override public void completed(SimpleHttpResponse result) { cf.complete(result); }
            @Override public void failed(Exception ex) { cf.completeExceptionally(ex); }
            @Override public void cancelled() { cf.cancel(false); }
        });
        return cf;
    }

    // 4 ------------------------------------------------------------------------------------------
    @Override
    public void timeouts() throws Exception {
        PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.ofSeconds(2))        // TCP connect
                        .setSocketTimeout(Timeout.ofSeconds(5))         // max idle between bytes
                        .build())
                .build();
        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(Timeout.ofSeconds(1))      // wait for a pooled connection
                .setResponseTimeout(Timeout.ofMilliseconds(500))        // wait for response
                .build();
        try (CloseableHttpClient client = HttpClients.custom()
                .setConnectionManager(cm).setDefaultRequestConfig(requestConfig).build()) {
            long t0 = System.nanoTime();
            try {
                client.execute(new HttpGet(u("/slow?ms=2000")), r -> EntityUtils.toString(r.getEntity()));
                Out.info("unexpected: no timeout");
            } catch (SocketTimeoutException e) {
                Out.info("SocketTimeoutException after %d ms: %s", (System.nanoTime() - t0) / 1_000_000, e.getMessage());
            }
            Out.info("knobs available: connect, socket(read idle), connection-request(pool wait), response; per-request override too");
        }
    }

    // 5 ------------------------------------------------------------------------------------------
    @Override
    public void redirects() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) { // default: follows redirects
            HttpGet noFollow = new HttpGet(u("/redirect"));
            noFollow.setConfig(RequestConfig.custom().setRedirectsEnabled(false).build());
            String r1 = client.execute(noFollow, r -> r.getCode() + " Location=" + r.getFirstHeader("Location").getValue());
            Out.info("redirectsEnabled=false -> status=%s", r1);

            HttpClientContext ctx = HttpClientContext.create();
            String r2 = client.execute(new HttpGet(u("/redirect")), ctx, r -> String.valueOf(r.getCode()));
            Out.info("default (follow)       -> status=%s redirectChain=%s", r2, ctx.getRedirectLocations().getAll());
        }
    }

    // 6 ------------------------------------------------------------------------------------------
    @Override
    public void retries() throws Exception {
        String key = "apache-" + UUID.randomUUID();
        // Built-in: retries idempotent requests on IOExceptions and on 429/503 (honours Retry-After).
        try (CloseableHttpClient client = HttpClients.custom()
                .setRetryStrategy(new DefaultHttpRequestRetryStrategy(3, TimeValue.ofMilliseconds(200)))
                .build()) {
            String result = client.execute(new HttpGet(u("/flaky?fails=2&key=" + key)),
                    r -> "status=" + r.getCode() + " body=" + EntityUtils.toString(r.getEntity()));
            Out.info("final %s (DefaultHttpRequestRetryStrategy, zero retry code)", result);
        }
    }

    // 7 ------------------------------------------------------------------------------------------
    @Override
    public void cookies() throws Exception {
        BasicCookieStore cookieStore = new BasicCookieStore();
        try (CloseableHttpClient client = HttpClients.custom().setDefaultCookieStore(cookieStore).build()) {
            client.execute(new HttpGet(u("/cookie/set")), r -> EntityUtils.toString(r.getEntity()));
            String body = client.execute(new HttpGet(u("/cookie/check")), r -> EntityUtils.toString(r.getEntity()));
            Out.info("%s", body);
            Out.info("cookie store: %s", cookieStore.getCookies());
            Out.info("note: a per-request HttpClientContext can carry its own cookie store (per-user sessions)");
        }
    }

    // 8 ------------------------------------------------------------------------------------------
    @Override
    public void basicAuth() throws Exception {
        BasicCredentialsProvider credentials = new BasicCredentialsProvider();
        credentials.setCredentials(new AuthScope("127.0.0.1", port),
                new UsernamePasswordCredentials(LocalTestServer.USER, LocalTestServer.PASSWORD.toCharArray()));
        try (CloseableHttpClient client = HttpClients.custom().setDefaultCredentialsProvider(credentials).build()) {
            String result = client.execute(new HttpGet(u("/secure")),
                    r -> "status=" + r.getCode() + " body=" + EntityUtils.toString(r.getEntity()));
            Out.info("CredentialsProvider -> %s", result);
            Out.info("auth schemes: Basic, Digest, Bearer, plus NTLM/SPNEGO (deprecated); creds scoped per host/realm; auth cache enables preemptive auth");
        }
    }

    // 9 ------------------------------------------------------------------------------------------
    @Override
    public void interceptors() throws Exception {
        try (CloseableHttpClient client = HttpClients.custom()
                // protocol-level interceptors: mutate request/response
                .addRequestInterceptorFirst((HttpRequestInterceptor) (request, entity, context) -> {
                    request.addHeader("X-Request-Id", UUID.randomUUID().toString().substring(0, 8));
                    request.addHeader("X-Client", "apache-poc");
                })
                .addResponseInterceptorLast((HttpResponseInterceptor) (response, entity, context) ->
                        Out.info("response interceptor: got %d", response.getCode()))
                // execution-chain interceptor: wraps the whole exchange (timing, metrics, tracing, circuit breaking...)
                .addExecInterceptorFirst("timing", (request, scope, chain) -> {
                    long t0 = System.nanoTime();
                    ClassicHttpResponse response = chain.proceed(request, scope);
                    Out.info("exec interceptor: %s %s -> %d in %d ms", request.getMethod(), request.getPath(),
                            response.getCode(), (System.nanoTime() - t0) / 1_000_000);
                    return response;
                })
                .build()) {
            String body = client.execute(new HttpGet(u("/headers")), r -> EntityUtils.toString(r.getEntity()));
            String seen = body.lines().filter(l -> l.startsWith("X-")).reduce((a, b) -> a + " ; " + b).orElse("");
            Out.info("server saw: %s", seen);
        }
    }

    // 10 -----------------------------------------------------------------------------------------
    @Override
    public void streaming() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            long t0 = System.nanoTime();
            client.execute(new HttpGet(u("/stream")), response -> {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(response.getEntity().getContent(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        Out.info("+%4d ms  %s", (System.nanoTime() - t0) / 1_000_000, line);
                    }
                }
                return null;
            });
            Out.info("async alternative: AbstractCharResponseConsumer / AbstractBinResponseConsumer (non-blocking)");
        }
    }

    // 11 -----------------------------------------------------------------------------------------
    @Override
    public void compression() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            // Classic client sends "Accept-Encoding: gzip, x-gzip, deflate" and decompresses transparently.
            String result = client.execute(new HttpGet(u("/gzip")), r -> {
                byte[] decoded = EntityUtils.toByteArray(r.getEntity());
                Header enc = r.getFirstHeader("Content-Encoding");
                return "wire=" + r.getFirstHeader("X-Wire-Length").getValue() + " bytes, decoded=" + decoded.length
                        + " bytes, Content-Encoding visible to app=" + (enc == null ? "none (already decoded)" : enc.getValue());
            });
            Out.info("automatic gzip -> %s", result);
            Out.info("disable with HttpClients.custom().disableContentCompression()");
        }
    }

    // 12 -----------------------------------------------------------------------------------------
    @Override
    public void multipart() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpPost post = new HttpPost(u("/upload"));
            post.setEntity(MultipartEntityBuilder.create()
                    .addTextBody("description", "a test upload")
                    .addBinaryBody("file", "hello file contents".getBytes(StandardCharsets.UTF_8),
                            ContentType.TEXT_PLAIN, "hello.txt")
                    .build());
            String result = client.execute(post, r -> "status=" + r.getCode() + " " + EntityUtils.toString(r.getEntity()));
            Out.info("%s", result);
        }
    }

    // 13 -----------------------------------------------------------------------------------------
    @Override
    public void connectionPooling() throws Exception {
        PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
                .setMaxConnTotal(10)
                .setMaxConnPerRoute(4)   // hard cap per host:port - protects the downstream service
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setTimeToLive(TimeValue.ofMinutes(5))
                        .setValidateAfterInactivity(TimeValue.ofSeconds(10))
                        .build())
                .build();
        try (CloseableHttpClient client = HttpClients.custom().setConnectionManager(cm)
                .evictIdleConnections(TimeValue.ofSeconds(30)).build()) {
            Set<String> seqPorts = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 20; i++) {
                seqPorts.add(client.execute(new HttpGet(u("/conn")), r -> EntityUtils.toString(r.getEntity())));
            }
            Out.info("20 sequential requests used %d TCP connection(s) (keep-alive reuse)", seqPorts.size());

            Set<String> parPorts = ConcurrentHashMap.newKeySet();
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    fs.add(pool.submit(() -> parPorts.add(
                            client.execute(new HttpGet(u("/conn?ms=200")), r -> EntityUtils.toString(r.getEntity())))));
                }
                for (Future<?> f : fs) f.get();
            }
            Out.info("20 concurrent requests used %d TCP connection(s) - capped by maxConnPerRoute=4", parPorts.size());
            Out.info("pool stats now: %s", cm.getTotalStats());
        }
    }

    // 14 -----------------------------------------------------------------------------------------
    @Override
    public void errorHandling() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            String r = client.execute(new HttpGet(u("/status/404")),
                    resp -> "status=" + resp.getCode() + " body=" + EntityUtils.toString(resp.getEntity()));
            Out.info("custom handler: 4xx/5xx are NOT exceptions: %s", r);
            try {
                client.execute(new HttpGet(u("/status/404")), new BasicHttpClientResponseHandler());
            } catch (HttpResponseException e) {
                Out.info("BasicHttpClientResponseHandler throws for >=300: %s (status %d)",
                        e.getClass().getSimpleName(), e.getStatusCode());
            }
            try {
                client.execute(new HttpGet("http://127.0.0.1:1/"), resp -> null);
            } catch (HttpHostConnectException e) {
                Out.info("transport failure -> %s", e.getClass().getName());
            }
        }
    }

    // bench --------------------------------------------------------------------------------------
    @Override
    public long[] benchmark(int requests) throws Exception {
        long seq;
        try (CloseableHttpClient client = HttpClients.custom()
                .setConnectionManager(PoolingHttpClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(50).setMaxConnTotal(100).build())
                .build()) {
            for (int i = 0; i < 200; i++) client.execute(new HttpGet(u("/conn")), r -> EntityUtils.toString(r.getEntity())); // warm-up
            long t0 = System.nanoTime();
            for (int i = 0; i < requests; i++) client.execute(new HttpGet(u("/conn")), r -> EntityUtils.toString(r.getEntity()));
            seq = (System.nanoTime() - t0) / 1_000_000;
        }

        try (CloseableHttpAsyncClient client = HttpAsyncClients.custom()
                .setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(50).setMaxConnTotal(100).build())
                .build()) {
            client.start();
            CompletableFuture.allOf(IntStream.range(0, 200).mapToObj(i -> execute(client, SimpleRequestBuilder.get(u("/conn")).build()))
                    .toArray(CompletableFuture[]::new)).join(); // warm-up
            Set<String> ports = ConcurrentHashMap.newKeySet();
            long t0 = System.nanoTime();
            CompletableFuture.allOf(IntStream.range(0, requests)
                    .mapToObj(i -> execute(client, SimpleRequestBuilder.get(u("/conn")).build()).thenAccept(r -> ports.add(r.getBodyText())))
                    .toArray(CompletableFuture[]::new)).join();
            long par = (System.nanoTime() - t0) / 1_000_000;
            client.close(CloseMode.GRACEFUL);
            return new long[]{seq, par, ports.size()};
        }
    }
}
