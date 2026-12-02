package poc.apache;

import org.apache.hc.client5.http.HttpHostConnectException;
import org.apache.hc.client5.http.HttpResponseException;
import org.apache.hc.client5.http.async.methods.SimpleHttpRequest;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.async.methods.SimpleRequestProducer;
import org.apache.hc.client5.http.async.methods.SimpleResponseConsumer;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.BearerToken;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.cache.HttpCacheContext;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.client5.http.cookie.BasicCookieStore;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.fluent.Executor;
import org.apache.hc.client5.http.fluent.Request;
import org.apache.hc.client5.http.impl.DefaultHttpRequestRetryStrategy;
import org.apache.hc.client5.http.impl.DefaultRedirectStrategy;
import org.apache.hc.client5.http.impl.DefaultSchemePortResolver;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.cache.CacheConfig;
import org.apache.hc.client5.http.impl.cache.CachingHttpClients;
import org.apache.hc.client5.http.impl.classic.BasicHttpClientResponseHandler;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.client5.http.ssl.HostnameVerificationPolicy;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.HttpRequestInterceptor;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.HttpResponseInterceptor;
import org.apache.hc.core5.http.Message;
import org.apache.hc.core5.http.Method;
import org.apache.hc.core5.http.ProtocolException;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.io.entity.BufferedHttpEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.InputStreamEntity;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.nio.ssl.TlsStrategy;
import org.apache.hc.core5.http.nio.support.BasicRequestProducer;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.http.ssl.TLS;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactive.ReactiveEntityProducer;
import org.apache.hc.core5.reactive.ReactiveResponseConsumer;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.reactivestreams.FlowAdapters;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import poc.ClientDemos;
import poc.Out;
import poc.TestEnv;
import poc.server.LocalTestServer;

import javax.net.ssl.SSLContext;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static poc.TestEnv.TLS_PASSWORD;

/**
 * Every scenario implemented with Apache HttpClient 5.x.
 * Uses the "classic" (blocking) API for most scenarios and the async API where concurrency matters.
 */
public final class ApacheDemos implements ClientDemos {

    private final TestEnv env;
    private final int port;

    public ApacheDemos(TestEnv env) {
        this.env = env;
        this.port = env.http().getPort();
    }

    @Override
    public String name() {
        return "Apache HttpClient 5";
    }

    private URI u(String path) {
        return env.http().resolve(path);
    }

    private static String body(ClassicHttpResponse r) throws IOException {
        try {
            return r.getEntity() == null ? "" : EntityUtils.toString(r.getEntity());
        } catch (org.apache.hc.core5.http.ParseException e) {
            throw new IOException(e);
        }
    }

    // -------------------------------------------------------------------------------------- basics
    @Override
    public void simpleGet() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            // A response handler guarantees the connection is released back to the pool.
            String result = client.execute(new HttpGet(u("/hello")), response ->
                    "status=" + response.getCode() + " version=" + response.getVersion() + " body=" + body(response));
            Out.info("%s", result);
            Out.info("note: classic API is HTTP/1.1 only; HTTP/2 requires the async client");
        }
    }

    @Override
    public void postJson() throws Exception {
        String json = """
                {"name":"widget","qty":3}""";
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpPost post = new HttpPost(u("/echo"));
            post.setEntity(new StringEntity(json, ContentType.APPLICATION_JSON));
            Out.info("%s", client.execute(post, r -> "status=" + r.getCode() + " " + body(r)));
        }
    }

    // -------------------------------------------------------------------------------------- HTTP/2
    @Override
    public void http2() throws Exception {
        TlsStrategy tls = ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build();
        for (HttpVersionPolicy policy : List.of(HttpVersionPolicy.NEGOTIATE, HttpVersionPolicy.FORCE_HTTP_1)) {
            try (CloseableHttpAsyncClient client = HttpAsyncClients.custom()
                    .setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                            .setTlsStrategy(tls)
                            .setDefaultTlsConfig(TlsConfig.custom().setVersionPolicy(policy).build())
                            .setMaxConnPerRoute(50).build())
                    .build()) {
                client.start();
                Out.info("pooled async, %-13s %s", policy + ":", burst(client));
            }
        }
        try (CloseableHttpAsyncClient client = HttpAsyncClients.customHttp2().setTlsStrategy(tls).build()) {
            client.start();
            Out.info("customHttp2() H2-only:       %s", burst(client));
        }
        Out.info("pooled client leases one connection per request even over HTTP/2; customHttp2() multiplexes");
        try (CloseableHttpClient classic = HttpClients.custom().setConnectionManager(
                PoolingHttpClientConnectionManagerBuilder.create().setTlsSocketStrategy((TlsSocketStrategy) 
                        ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build()).build()).build()) {
            Out.info("classic client:              %s", classic.execute(new HttpGet(env.h2().resolve("/r")), r -> r.getVersion() + " (always HTTP/1.1)"));
        }
    }

    /** 20 concurrent requests with a 300 ms server delay; reports protocol, connections used and wall time. */
    private String burst(CloseableHttpAsyncClient client) {
        execute(client, SimpleRequestBuilder.get(env.h2().resolve("/warmup")).build()).join();
        long t0 = System.nanoTime();
        List<SimpleHttpResponse> responses = IntStream.range(0, 20)
                .mapToObj(i -> execute(client, SimpleRequestBuilder.get(env.h2().resolve("/r?ms=300")).build()))
                .toList().stream().map(CompletableFuture::join).toList();
        long ms = (System.nanoTime() - t0) / 1_000_000;
        Set<String> ports = ConcurrentHashMap.newKeySet();
        responses.forEach(r -> ports.add(r.getBodyText().substring(r.getBodyText().indexOf("clientPort=") + 11)));
        return "20 concurrent -> %s, %2d TCP connection(s), %d ms".formatted(responses.getFirst().getVersion(), ports.size(), ms);
    }

    // -------------------------------------------------------------------------------------- async & reactive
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

    @Override
    public void reactive() throws Exception {
        try (CloseableHttpAsyncClient client = HttpAsyncClients.createDefault()) {
            client.start();
            // Response body as an org.reactivestreams.Publisher<ByteBuffer> (httpcore5-reactive).
            ReactiveResponseConsumer consumer = new ReactiveResponseConsumer();
            client.execute(SimpleRequestProducer.create(SimpleRequestBuilder.get(u("/stream")).build()), consumer, null);
            Message<HttpResponse, Publisher<ByteBuffer>> message = consumer.getResponseFuture().get();
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong bytes = new AtomicLong();
            AtomicInteger signals = new AtomicInteger();
            message.getBody().subscribe(new Subscriber<>() {
                private Subscription subscription;

                @Override public void onSubscribe(Subscription s) { subscription = s; s.request(1); }
                @Override public void onNext(ByteBuffer b) {
                    signals.incrementAndGet();
                    bytes.addAndGet(b.remaining());
                    subscription.request(1); // back-pressure
                }
                @Override public void onError(Throwable t) { done.countDown(); }
                @Override public void onComplete() { done.countDown(); }
            });
            done.await();
            Out.info("response Reactive Streams Publisher: %d onNext signals, %d bytes, back-pressure via request(1)",
                    signals.get(), bytes.get());

            // Request body from a Reactive Streams Publisher (here a JDK SubmissionPublisher, adapted).
            SubmissionPublisher<ByteBuffer> publisher = new SubmissionPublisher<>();
            ReactiveEntityProducer producer = new ReactiveEntityProducer(
                    FlowAdapters.toPublisher(publisher), -1, ContentType.APPLICATION_OCTET_STREAM, null);
            Future<SimpleHttpResponse> upload = client.execute(
                    new BasicRequestProducer(Method.POST, u("/sink"), producer), SimpleResponseConsumer.create(), null);
            awaitSubscriber(publisher);
            for (int i = 0; i < 8; i++) publisher.submit(ByteBuffer.wrap(new byte[1024 * 1024]));
            publisher.close();
            Out.info("request Reactive Streams Publisher (8 x 1 MiB): %s", upload.get().getBodyText());
            Out.info("uses org.reactivestreams types: plugs straight into Reactor / RxJava");
        }
    }

    /** SubmissionPublisher drops items published before anyone subscribes. */
    private static void awaitSubscriber(SubmissionPublisher<?> publisher) throws InterruptedException {
        for (int i = 0; i < 500 && publisher.getNumberOfSubscribers() == 0; i++) Thread.sleep(10);
    }

    // -------------------------------------------------------------------------------------- pooling
    @Override
    public void connectionPooling() throws Exception {
        PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
                .setMaxConnTotal(10)
                .setMaxConnPerRoute(4)   // hard cap per host:port - protects the downstream service
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setTimeToLive(TimeValue.ofMinutes(5))                // hard max age of a connection
                        .setValidateAfterInactivity(TimeValue.ofSeconds(10))  // stale check before reuse
                        .build())
                .build();
        try (CloseableHttpClient client = HttpClients.custom().setConnectionManager(cm)
                .evictIdleConnections(TimeValue.ofSeconds(1))  // background evictor thread
                .evictExpiredConnections()
                .build()) {
            Set<String> seqPorts = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 20; i++) seqPorts.add(client.execute(new HttpGet(u("/conn")), ApacheDemos::body));
            Out.info("20 sequential requests used %d TCP connection(s) (keep-alive reuse)", seqPorts.size());

            Set<String> parPorts = ConcurrentHashMap.newKeySet();
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    fs.add(pool.submit(() -> parPorts.add(client.execute(new HttpGet(u("/conn?ms=200")), ApacheDemos::body))));
                }
                for (Future<?> f : fs) f.get();
            }
            Out.info("20 concurrent requests used %d TCP connection(s) - capped by maxConnPerRoute=4", parPorts.size());

            String before = client.execute(new HttpGet(u("/conn")), ApacheDemos::body);
            Out.info("pool stats now:        %s", cm.getTotalStats());
            Thread.sleep(3000);
            Out.info("after 3 s idle:        %s (evictIdleConnections=1s)", cm.getTotalStats());
            String after = client.execute(new HttpGet(u("/conn")), ApacheDemos::body);
            Out.info("port %s -> %s => %s", before, after, before.equals(after) ? "reused" : "idle connection was evicted");
        }
    }

    // -------------------------------------------------------------------------------------- fluent
    @Override
    public void fluent() throws Exception {
        // httpclient5-fluent: one expression per call, shared pooled client behind the scenes.
        String hello = Request.get(u("/hello")).execute().returnContent().asString();
        String echo = Request.post(u("/echo"))
                .bodyString("{\"a\":1}", ContentType.APPLICATION_JSON)
                .responseTimeout(Timeout.ofSeconds(2))
                .execute().returnContent().asString();
        String secure = Executor.newInstance()
                .auth(new HttpHost("127.0.0.1", port), LocalTestServer.USER, LocalTestServer.PASSWORD.toCharArray())
                .execute(Request.get(u("/secure"))).returnContent().asString();
        Out.info("GET  -> %s", hello);
        Out.info("POST -> %s", echo);
        Out.info("Executor with credentials -> %s", secure);
        try {
            Request.get(u("/status/404")).execute().returnContent();
        } catch (HttpResponseException e) {
            Out.info("returnContent() on 404 -> %s (status checked for you)", e.getClass().getSimpleName());
        }
    }

    // -------------------------------------------------------------------------------------- streaming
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

            // Upload 64 MiB from a lazily generated InputStream: length -1 => chunked, never held in memory.
            long size = 64L * 1024 * 1024;
            HttpPost post = new HttpPost(u("/sink"));
            post.setEntity(new InputStreamEntity(TestEnv.generated(size), -1, ContentType.APPLICATION_OCTET_STREAM));
            Out.info("streamed upload of 64 MiB: %s", client.execute(post, ApacheDemos::body));
            Out.info("other entities: FileEntity, EntityTemplate (write to OutputStream); async: AbstractBinResponseConsumer");
        }
    }

    // -------------------------------------------------------------------------------------- compression
    @Override
    public void compression() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            // Classic client sends "Accept-Encoding: gzip, x-gzip, deflate" and decompresses transparently.
            for (String enc : List.of("gzip", "deflate")) {
                String result = client.execute(new HttpGet(u("/" + enc)), r -> {
                    byte[] decoded = EntityUtils.toByteArray(r.getEntity());
                    Header ce = r.getFirstHeader("Content-Encoding");
                    return "wire=" + r.getFirstHeader("X-Wire-Length").getValue() + " bytes, decoded=" + decoded.length
                            + " bytes, Content-Encoding seen by app=" + (ce == null ? "none (already decoded)" : ce.getValue());
                });
                Out.info("automatic %-7s -> %s", enc, result);
            }
            Out.info("disable with HttpClients.custom().disableContentCompression()");
        }
    }

    @Override
    public void multipart() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpPost post = new HttpPost(u("/upload"));
            post.setEntity(MultipartEntityBuilder.create()
                    .addTextBody("description", "a test upload")
                    .addBinaryBody("file", "hello file contents".getBytes(StandardCharsets.UTF_8),
                            ContentType.TEXT_PLAIN, "hello.txt")
                    .build());
            Out.info("%s", client.execute(post, r -> "status=" + r.getCode() + " " + body(r)));
        }
    }

    // -------------------------------------------------------------------------------------- interceptors
    @Override
    public void interceptors() throws Exception {
        try (CloseableHttpClient client = HttpClients.custom()
                // protocol-level interceptors: mutate request/response headers for every call
                .addRequestInterceptorFirst((HttpRequestInterceptor) (request, entity, context) ->
                        request.addHeader("X-Request-Id", UUID.randomUUID().toString().substring(0, 8)))
                .addResponseInterceptorLast((HttpResponseInterceptor) (response, entity, context) ->
                        Out.info("response interceptor: %d content-type=%s", response.getCode(),
                                entity == null ? "-" : entity.getContentType()))
                // execution-chain interceptor: wraps the whole exchange, can read/replace payloads
                .addExecInterceptorFirst("payload-logger", (request, scope, chain) -> {
                    String reqBody = request.getEntity() != null && request.getEntity().isRepeatable()
                            ? EntityUtils.toString(request.getEntity()) : "-";
                    Out.info("exec interceptor > %s %s body=%s", request.getMethod(), request.getPath(), reqBody);
                    long t0 = System.nanoTime();
                    ClassicHttpResponse response = chain.proceed(request, scope);
                    if (response.getEntity() != null) {
                        response.setEntity(new BufferedHttpEntity(response.getEntity())); // re-readable by caller
                    }
                    Out.info("exec interceptor < %d in %d ms body=%s", response.getCode(),
                            (System.nanoTime() - t0) / 1_000_000, Out.oneLine(body(response)));
                    return response;
                })
                .build()) {
            HttpPost post = new HttpPost(u("/echo"));
            post.setEntity(new StringEntity("{\"order\":42}", ContentType.APPLICATION_JSON));
            Out.info("caller got: %s", client.execute(post, ApacheDemos::body));
            Out.info("interceptors also run on redirects/retries; callers cannot bypass them");
        }
    }

    // -------------------------------------------------------------------------------------- TLS
    @Override
    public void tls() throws Exception {
        URI info = env.https().resolve("/tlsinfo");
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            Out.info("default JVM truststore      -> %s", attempt(client, info));
        }
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build())) {
            Out.info("custom truststore           -> %s", attempt(client, info));
        }
        SSLContext withCert = SSLContexts.custom()
                .loadTrustMaterial(TestEnv.tlsUrl("truststore.p12"), TLS_PASSWORD)
                .loadKeyMaterial(TestEnv.tlsUrl("client.p12"), TLS_PASSWORD, TLS_PASSWORD)
                .build();
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) ClientTlsStrategyBuilder.create().setSslContext(withCert).build())) {
            Out.info("+ client cert (mTLS)        -> %s", attempt(client, info));
        }
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) ClientTlsStrategyBuilder.create().setSslContext(trustOnly())
                .setTlsVersions(TLS.V_1_2)
                .setCiphers("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256")
                .build())) {
            Out.info("pinned TLSv1.2 + one cipher -> %s", attempt(client, info));
        }
        URI wrong = env.wrongHost().resolve("/tlsinfo");
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build())) {
            Out.info("cert for wrong.example      -> %s", attempt(client, wrong));
        }
        ClientTlsStrategyBuilder lenient = ClientTlsStrategyBuilder.create().setSslContext(trustOnly())
                .setHostnameVerifier(NoopHostnameVerifier.INSTANCE); // per client; test-only!
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) lenient.build())) {
            Out.info("  + NoopHostnameVerifier    -> %s", attempt(client, wrong));
        }
        // GOTCHA (5.4): default policy BOTH also runs JSSE's own endpoint check; CLIENT leaves only Apache's verifier.
        lenient.setHostnameVerificationPolicy(HostnameVerificationPolicy.CLIENT);
        try (CloseableHttpClient client = tlsClient((TlsSocketStrategy) lenient.build())) {
            Out.info("  + policy CLIENT           -> %s", attempt(client, wrong));
        }
    }

    private static SSLContext trustOnly() throws Exception {
        return SSLContexts.custom().loadTrustMaterial(TestEnv.tlsUrl("truststore.p12"), TLS_PASSWORD).build();
    }

    private static CloseableHttpClient tlsClient(TlsSocketStrategy tls) {
        return HttpClients.custom().setConnectionManager(
                PoolingHttpClientConnectionManagerBuilder.create().setTlsSocketStrategy((TlsSocketStrategy) tls).build()).build();
    }

    private static String attempt(CloseableHttpClient client, URI uri) {
        try {
            return client.execute(new HttpGet(uri), ApacheDemos::body);
        } catch (IOException e) {
            return "FAILED " + e.getClass().getSimpleName() + ": " + Out.oneLine(String.valueOf(e.getMessage()));
        }
    }

    // -------------------------------------------------------------------------------------- auth
    @Override
    public void authentication() throws Exception {
        BasicCredentialsProvider credentials = new BasicCredentialsProvider();
        credentials.setCredentials(new AuthScope("127.0.0.1", port),
                new UsernamePasswordCredentials(LocalTestServer.USER, LocalTestServer.PASSWORD.toCharArray()));
        try (CloseableHttpClient client = HttpClients.custom().setDefaultCredentialsProvider(credentials).build()) {
            Out.info("Basic  via CredentialsProvider -> %s", client.execute(new HttpGet(u("/secure")), r -> r.getCode() + " " + body(r)));
            Out.info("Digest via CredentialsProvider -> %s (same credentials, scheme picked from the challenge)",
                    client.execute(new HttpGet(u("/digest")), r -> r.getCode() + " " + body(r)));
        }
        BasicCredentialsProvider tokens = new BasicCredentialsProvider();
        tokens.setCredentials(new AuthScope("127.0.0.1", port), new BearerToken(LocalTestServer.BEARER_TOKEN));
        try (CloseableHttpClient client = HttpClients.custom().setDefaultCredentialsProvider(tokens).build()) {
            Out.info("Bearer via BearerToken creds   -> %s", client.execute(new HttpGet(u("/bearer")), r -> r.getCode() + " " + body(r)));
        }
        Out.info("NTLM + Kerberos/SPNEGO: NTLMScheme / SPNegoScheme ship in 5.x but are deprecated; not demoed (need AD/KDC)");
    }

    // -------------------------------------------------------------------------------------- cookies
    @Override
    public void cookies() throws Exception {
        BasicCookieStore cookieStore = new BasicCookieStore();
        try (CloseableHttpClient client = HttpClients.custom().setDefaultCookieStore(cookieStore).build()) {
            client.execute(new HttpGet(u("/cookie/set")), ApacheDemos::body);
            Out.info("/cookie/check        sends %s", client.execute(new HttpGet(u("/cookie/check")), ApacheDemos::body));
            Out.info("/cookie/admin/check  sends %s", client.execute(new HttpGet(u("/cookie/admin/check")), ApacheDemos::body));
            Thread.sleep(1500);
            Out.info("after 1.5 s (temp Max-Age=1) %s", client.execute(new HttpGet(u("/cookie/check")), ApacheDemos::body));

            // One client, separate cookie jars per user via HttpClientContext:
            HttpClientContext alice = HttpClientContext.create();
            alice.setCookieStore(new BasicCookieStore());
            HttpClientContext bob = HttpClientContext.create();
            bob.setCookieStore(new BasicCookieStore());
            client.execute(new HttpGet(u("/cookie/set")), alice, ApacheDemos::body);
            Out.info("per-context jars: alice %s | bob %s",
                    client.execute(new HttpGet(u("/cookie/check")), alice, ApacheDemos::body),
                    client.execute(new HttpGet(u("/cookie/check")), bob, ApacheDemos::body));
            Out.info("cookie spec selectable per request: RequestConfig.setCookieSpec(StandardCookieSpec.STRICT|RELAXED|IGNORE)");
        }
    }

    // -------------------------------------------------------------------------------------- redirects
    @Override
    public void redirects() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) { // default: follows redirects
            HttpGet noFollow = new HttpGet(u("/redirect"));
            noFollow.setConfig(RequestConfig.custom().setRedirectsEnabled(false).build());
            Out.info("redirectsEnabled=false -> %s", client.execute(noFollow, r -> r.getCode() + " Location=" + r.getFirstHeader("Location").getValue()));

            for (int code : new int[]{301, 302, 303, 307, 308}) {
                HttpPost post = new HttpPost(u("/redirect/" + code));
                post.setEntity(new StringEntity("payload"));
                HttpClientContext ctx = HttpClientContext.create();
                String r = client.execute(post, ctx, resp -> resp.getCode() + "  " + body(resp));
                Out.info("POST -> %d -> %s", code, r);
            }
            try {
                client.execute(new HttpGet(u("/redirect/loop")), ApacheDemos::body);
            } catch (IOException e) {
                Out.info("redirect loop (default)       -> %s: %s", e.getClass().getSimpleName(), cause(e));
            }
            HttpGet capped = new HttpGet(u("/redirect/loop"));
            capped.setConfig(RequestConfig.custom().setCircularRedirectsAllowed(true).setMaxRedirects(3).build());
            try {
                client.execute(capped, ApacheDemos::body);
            } catch (IOException e) {
                Out.info("loop, circular allowed, max=3 -> %s: %s", e.getClass().getSimpleName(), cause(e));
            }
        }
        // Custom rule: never follow redirects that leave our host.
        try (CloseableHttpClient client = HttpClients.custom().setRedirectStrategy(new DefaultRedirectStrategy() {
            @Override
            public boolean isRedirected(HttpRequest request, HttpResponse response, HttpContext context) throws ProtocolException {
                if (!super.isRedirected(request, response, context)) return false;
                URI target = URI.create(response.getFirstHeader("Location").getValue());
                return !target.isAbsolute() || "127.0.0.1".equals(target.getHost());
            }
        }).build()) {
            Out.info("offsite + custom RedirectStrategy -> %s",
                    client.execute(new HttpGet(u("/redirect/offsite")), r -> r.getCode() + " not followed, Location=" + r.getFirstHeader("Location").getValue()));
        }
    }

    private static String cause(Throwable e) {
        Throwable c = e.getCause() != null ? e.getCause() : e;
        return c.getClass().getSimpleName() + " " + c.getMessage();
    }

    // -------------------------------------------------------------------------------------- proxy
    @Override
    public void proxy() throws Exception {
        env.proxy().drain();
        HttpHost proxy = new HttpHost(env.httpProxy().getHostString(), env.httpProxy().getPort());
        try (CloseableHttpClient client = HttpClients.custom().setProxy(proxy).build()) {
            String body = client.execute(new HttpGet(u("/hello")), ApacheDemos::body);
            Out.info("HTTP proxy, http://   -> %s | proxy saw %s", body, env.proxy().drain());
        }
        try (CloseableHttpClient client = HttpClients.custom().setProxy(proxy).setConnectionManager(
                PoolingHttpClientConnectionManagerBuilder.create().setTlsSocketStrategy((TlsSocketStrategy) 
                        ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build()).build()).build()) {
            String body = client.execute(new HttpGet(env.https().resolve("/hello")), ApacheDemos::body);
            Out.info("HTTP proxy, https://  -> %s | proxy saw %s", body, env.proxy().drain());
        }
        try (CloseableHttpClient client = HttpClients.custom().setConnectionManager(
                PoolingHttpClientConnectionManagerBuilder.create().setDefaultSocketConfig(
                        SocketConfig.custom().setSocksProxyAddress(env.socksProxy()).build()).build()).build()) {
            String body = client.execute(new HttpGet(u("/hello")), ApacheDemos::body);
            Out.info("SOCKS proxy           -> %s | proxy saw %s", body, env.proxy().drain());
        }
        // Routing rule: only the HTTPS service goes through the proxy, everything else direct.
        int httpsPort = env.https().getPort();
        try (CloseableHttpClient client = HttpClients.custom()
                .setRoutePlanner(new DefaultRoutePlanner(DefaultSchemePortResolver.INSTANCE) {
                    @Override
                    protected HttpHost determineProxy(HttpHost target, HttpContext context) {
                        return target.getPort() == httpsPort ? proxy : null;
                    }
                })
                .setConnectionManager(PoolingHttpClientConnectionManagerBuilder.create().setTlsSocketStrategy((TlsSocketStrategy) 
                        ClientTlsStrategyBuilder.create().setSslContext(trustOnly()).build()).build())
                .build()) {
            client.execute(new HttpGet(u("/hello")), ApacheDemos::body);
            client.execute(new HttpGet(env.https().resolve("/hello")), ApacheDemos::body);
            Out.info("HttpRoutePlanner rule -> http + https sent, proxy saw %s", env.proxy().drain());
        }
        Out.info("proxy auth: CredentialsProvider scoped to the proxy host (Basic/Digest/NTLM)");
    }

    // -------------------------------------------------------------------------------------- timeouts & retries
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
                client.execute(new HttpGet(u("/slow?ms=2000")), ApacheDemos::body);
                Out.info("unexpected: no timeout");
            } catch (SocketTimeoutException e) {
                Out.info("SocketTimeoutException after %d ms: %s", (System.nanoTime() - t0) / 1_000_000, e.getMessage());
            }
            Out.info("knobs available: connect, socket(read idle), connection-request(pool wait), response; per-request override too");
        }
    }

    @Override
    public void retries() throws Exception {
        try (CloseableHttpClient client = HttpClients.custom().disableAutomaticRetries().build()) {
            try {
                client.execute(new HttpGet(u("/drop?fails=1&key=apache-raw-" + UUID.randomUUID())), ApacheDemos::body);
                Out.info("retries disabled, connection dropped -> unexpectedly succeeded");
            } catch (IOException e) {
                Out.info("retries disabled, connection dropped -> %s", e.getClass().getSimpleName());
            }
        }
        // Built-in: retries idempotent requests on I/O errors and on 429/503 (honours Retry-After).
        // Subclassed here only to make the back-off exponential.
        DefaultHttpRequestRetryStrategy exponential = new DefaultHttpRequestRetryStrategy(3, TimeValue.ofMilliseconds(100)) {
            @Override
            public TimeValue getRetryInterval(HttpResponse response, int execCount, HttpContext context) {
                return TimeValue.ofMilliseconds(100L << (execCount - 1));
            }
        };
        try (CloseableHttpClient client = HttpClients.custom().setRetryStrategy(exponential).build()) {
            Out.info("retry strategy, 503 twice            -> %s", client.execute(
                    new HttpGet(u("/flaky?fails=2&key=apache-" + UUID.randomUUID())), r -> r.getCode() + " " + body(r)));
            Out.info("retry strategy, dropped once         -> %s", client.execute(
                    new HttpGet(u("/drop?fails=1&key=apache-" + UUID.randomUUID())), r -> r.getCode() + " " + body(r)));
        }
        Out.info("note: HttpClients.createDefault() already retries once (1 s) on I/O errors and 429/503");
    }

    // -------------------------------------------------------------------------------------- caching
    @Override
    public void caching() throws Exception {
        try (CloseableHttpClient cached = CachingHttpClients.custom()
                .setCacheConfig(CacheConfig.custom().setMaxCacheEntries(1000).setMaxObjectSize(1_000_000).build())
                .build();
             CloseableHttpClient plain = HttpClients.createDefault()) {
            for (String kind : List.of("max-age", "etag")) {
                String key = "apache-" + kind + "-" + UUID.randomUUID();
                List<String> statuses = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    HttpCacheContext ctx = HttpCacheContext.create();
                    cached.execute(new HttpGet(u("/cache/" + kind + "/" + key)), ctx, ApacheDemos::body);
                    statuses.add(String.valueOf(ctx.getCacheResponseStatus()));
                }
                Out.info("3 GETs %-8s -> %s | %s", kind, statuses,
                        plain.execute(new HttpGet(u("/cache/stats/" + key)), ApacheDemos::body));
            }
            Out.info("storage: in-memory (default), Ehcache or Memcached backends; async variant: CachingHttpAsyncClients");
        }
    }

    // -------------------------------------------------------------------------------------- errors
    @Override
    public void errorHandling() throws Exception {
        try (CloseableHttpClient client = HttpClients.createDefault()) {
            String r = client.execute(new HttpGet(u("/status/404")), resp -> "status=" + resp.getCode() + " body=" + body(resp));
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

    // -------------------------------------------------------------------------------------- bench
    @Override
    public long[] benchmark(int requests) throws Exception {
        long seq;
        try (CloseableHttpClient client = HttpClients.custom()
                .setConnectionManager(PoolingHttpClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(50).setMaxConnTotal(100).build())
                .build()) {
            for (int i = 0; i < 200; i++) client.execute(new HttpGet(u("/conn")), ApacheDemos::body); // warm-up
            long t0 = System.nanoTime();
            for (int i = 0; i < requests; i++) client.execute(new HttpGet(u("/conn")), ApacheDemos::body);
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
