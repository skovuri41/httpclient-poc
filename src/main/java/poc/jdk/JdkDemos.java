package poc.jdk;

import poc.ClientDemos;
import poc.Out;
import poc.TestEnv;
import poc.server.LocalTestServer;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.ConnectException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;

import static poc.TestEnv.TLS_PASSWORD;

/**
 * Every scenario implemented with {@code java.net.http.HttpClient} (JDK 11+, AutoCloseable since 21).
 * Zero dependencies. Where the JDK has no built-in feature, the code shows the manual workaround.
 */
public final class JdkDemos implements ClientDemos {

    private final TestEnv env;

    public JdkDemos(TestEnv env) {
        this.env = env;
    }

    @Override
    public String name() {
        return "JDK HttpClient";
    }

    private URI u(String path) {
        return env.http().resolve(path);
    }

    private HttpRequest get(String path) {
        return HttpRequest.newBuilder(u(path)).build();
    }

    // -------------------------------------------------------------------------------------- basics
    @Override
    public void simpleGet() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(u("/hello")).GET().build();
            HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
            Out.info("status=%d version=%s body=%s", response.statusCode(), response.version(), response.body());
            Out.info("note: default version is HTTP_2; over plain http it falls back to %s", response.version());
        }
    }

    @Override
    public void postJson() throws Exception {
        String json = """
                {"name":"widget","qty":3}""";
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(u("/echo"))
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString(json))
                    .build();
            HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
            Out.info("status=%d %s", response.statusCode(), response.body());
        }
    }

    // -------------------------------------------------------------------------------------- HTTP/2
    @Override
    public void http2() throws Exception {
        SSLContext ssl = sslContext(false);
        for (HttpClient.Version version : List.of(HttpClient.Version.HTTP_2, HttpClient.Version.HTTP_1_1)) {
            try (HttpClient client = HttpClient.newBuilder().sslContext(ssl).version(version).build()) {
                client.send(HttpRequest.newBuilder(env.h2().resolve("/warmup")).build(), BodyHandlers.ofString());
                long t0 = System.nanoTime();
                List<HttpResponse<String>> responses = IntStream.range(0, 20)
                        .mapToObj(i -> client.sendAsync(HttpRequest.newBuilder(env.h2().resolve("/r?ms=300")).build(),
                                BodyHandlers.ofString()))
                        .toList().stream().map(CompletableFuture::join).toList();
                long ms = (System.nanoTime() - t0) / 1_000_000;
                Set<String> ports = ConcurrentHashMap.newKeySet();
                responses.forEach(r -> ports.add(r.body().substring(r.body().indexOf("clientPort=") + 11)));
                Out.info(".version(%-8s) 20 concurrent -> negotiated %s via ALPN, %2d TCP connection(s), %d ms",
                        version, responses.getFirst().version(), ports.size(), ms);
            }
        }
        Out.info("HTTP/2 is the default and multiplexes automatically. h2c (cleartext) only via Upgrade, no prior-knowledge.");
        Out.info("interop: needs -Djdk.httpclient.maxstreams>0 against Apache httpcore5-h2 servers (set in App)");
    }

    // -------------------------------------------------------------------------------------- async & reactive
    @Override
    public void asyncConcurrent() throws Exception {
        // sendAsync returns a CompletableFuture natively - no adapter needed.
        try (HttpClient client = HttpClient.newBuilder()
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build()) {
            long t0 = System.nanoTime();
            List<CompletableFuture<String>> futures = IntStream.range(0, 10)
                    .mapToObj(i -> HttpRequest.newBuilder(u("/slow?ms=300&id=" + i)).build())
                    .map(req -> client.sendAsync(req, BodyHandlers.ofString()).thenApply(HttpResponse::body))
                    .toList();
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
            long ms = (System.nanoTime() - t0) / 1_000_000;
            Out.info("10 x 300ms requests completed in %d ms (sequential would be ~3000 ms)", ms);
            Out.info("first result: %s", futures.getFirst().join());
        }
    }

    @Override
    public void reactive() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            // Response body as a java.util.concurrent.Flow.Publisher, consumed with back-pressure (request(1)).
            HttpResponse<Flow.Publisher<List<ByteBuffer>>> response =
                    client.send(get("/stream"), BodyHandlers.ofPublisher());
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong bytes = new AtomicLong();
            AtomicInteger signals = new AtomicInteger();
            response.body().subscribe(new Flow.Subscriber<>() {
                private Flow.Subscription subscription;

                @Override public void onSubscribe(Flow.Subscription s) { subscription = s; s.request(1); }
                @Override public void onNext(List<ByteBuffer> item) {
                    signals.incrementAndGet();
                    item.forEach(b -> bytes.addAndGet(b.remaining()));
                    subscription.request(1); // back-pressure: ask for the next chunk only when ready
                }
                @Override public void onError(Throwable t) { done.countDown(); }
                @Override public void onComplete() { done.countDown(); }
            });
            done.await();
            Out.info("response Flow.Publisher: %d onNext signals, %d bytes, back-pressure via request(1)", signals.get(), bytes.get());

            // Request body from a Flow.Publisher: data is produced while the request is already in flight.
            SubmissionPublisher<ByteBuffer> publisher = new SubmissionPublisher<>();
            CompletableFuture<HttpResponse<String>> upload = client.sendAsync(
                    HttpRequest.newBuilder(u("/sink")).POST(BodyPublishers.fromPublisher(publisher)).build(),
                    BodyHandlers.ofString());
            // SubmissionPublisher drops items published before anyone subscribes: wait for the client.
            for (int i = 0; i < 500 && publisher.getNumberOfSubscribers() == 0; i++) Thread.sleep(10);
            for (int i = 0; i < 8; i++) publisher.submit(ByteBuffer.wrap(new byte[1024 * 1024]));
            publisher.close();
            Out.info("request Flow.Publisher (8 x 1 MiB): %s", upload.join().body());
            Out.info("Flow is the JDK copy of Reactive Streams; bridge to Reactor/RxJava with org.reactivestreams.FlowAdapters");
        }
    }

    // -------------------------------------------------------------------------------------- pooling
    @Override
    public void connectionPooling() throws Exception {
        // Pool is internal. Only tunables are JVM-wide system properties read once at class-load:
        //   -Djdk.httpclient.connectionPoolSize=N   (idle pool size, 0 = unbounded)
        //   -Djdk.httpclient.keepalive.timeout=S    (idle eviction; App sets 2 s for this demo, default 30 s)
        // There is NO max-connections-per-host limit for HTTP/1.1.
        try (HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            Set<String> seqPorts = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 20; i++) seqPorts.add(client.send(get("/conn"), BodyHandlers.ofString()).body());
            Out.info("20 sequential requests used %d TCP connection(s) (keep-alive reuse)", seqPorts.size());

            Set<String> parPorts = ConcurrentHashMap.newKeySet();
            List<CompletableFuture<Void>> fs = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                fs.add(client.sendAsync(get("/conn?ms=200"), BodyHandlers.ofString()).thenAccept(r -> parPorts.add(r.body())));
            }
            CompletableFuture.allOf(fs.toArray(CompletableFuture[]::new)).join();
            Out.info("20 concurrent requests used %d TCP connection(s) - no per-host cap you can configure", parPorts.size());

            String before = client.send(get("/conn"), BodyHandlers.ofString()).body();
            Thread.sleep(3000);
            String after = client.send(get("/conn"), BodyHandlers.ofString()).body();
            Out.info("idle 3 s (keepalive.timeout=%ss): port %s -> %s => %s", System.getProperty("jdk.httpclient.keepalive.timeout"),
                    before, after, before.equals(after) ? "reused" : "idle connection was evicted");
            Out.info("no pool stats, no per-client eviction settings, no stale-connection validation knob");
        }
    }

    // -------------------------------------------------------------------------------------- fluent
    @Override
    public void fluent() throws Exception {
        // There is no separate facade: the builder API is the fluent API. One expression per call:
        try (HttpClient client = HttpClient.newHttpClient()) {
            String hello = client.send(HttpRequest.newBuilder(u("/hello")).build(), BodyHandlers.ofString()).body();
            String echo = client.send(HttpRequest.newBuilder(u("/echo"))
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString("{\"a\":1}")).build(), BodyHandlers.ofString()).body();
            Out.info("GET  -> %s", hello);
            Out.info("POST -> %s", echo);
            Out.info("still need a client instance; status is not checked for you (no returnContent()-style helper)");
        }
    }

    // -------------------------------------------------------------------------------------- streaming
    @Override
    public void streaming() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            long t0 = System.nanoTime();
            // BodyHandlers.ofLines() gives a lazy Stream<String> that yields lines as chunks arrive.
            HttpResponse<Stream<String>> r = client.send(get("/stream"), BodyHandlers.ofLines());
            try (Stream<String> lines = r.body()) {
                lines.forEach(line -> Out.info("+%4d ms  %s", (System.nanoTime() - t0) / 1_000_000, line));
            }

            // Upload 64 MiB from a lazily generated InputStream: never held in memory.
            long size = 64L * 1024 * 1024;
            HttpResponse<String> up = client.send(HttpRequest.newBuilder(u("/sink"))
                    .POST(BodyPublishers.ofInputStream(() -> TestEnv.generated(size))).build(), BodyHandlers.ofString());
            Out.info("streamed upload of 64 MiB: %s", up.body());
            Out.info("other bodies: BodyPublishers.ofFile(path), BodyHandlers.ofFile/ofInputStream/ofPublisher");
        }
    }

    // -------------------------------------------------------------------------------------- compression
    @Override
    public void compression() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            // Without asking, the server sends plain text: the JDK client never negotiates compression.
            HttpResponse<byte[]> plain = client.send(get("/gzip"), BodyHandlers.ofByteArray());
            Out.info("no Accept-Encoding   -> wire=%s bytes, body=%d bytes",
                    plain.headers().firstValue("X-Wire-Length").orElse("?"), plain.body().length);

            for (String enc : List.of("gzip", "deflate")) {
                HttpResponse<byte[]> r = client.send(HttpRequest.newBuilder(u("/" + enc))
                        .header("Accept-Encoding", enc).build(), BodyHandlers.ofByteArray());
                Out.info("manual %-7s       -> wire=%s bytes, decoded=%d bytes (you write the decoder)",
                        enc, r.headers().firstValue("X-Wire-Length").orElse("?"), decode(r).length);
            }
        }
    }

    private static byte[] decode(HttpResponse<byte[]> r) throws IOException {
        String enc = r.headers().firstValue("Content-Encoding").orElse("identity");
        InputStream raw = new ByteArrayInputStream(r.body());
        try (InputStream in = switch (enc) {
            case "gzip" -> new GZIPInputStream(raw);
            case "deflate" -> new InflaterInputStream(raw);
            default -> raw;
        }) {
            return in.readAllBytes();
        }
    }

    @Override
    public void multipart() throws Exception {
        // No multipart support: build the body by hand.
        String boundary = "----poc" + UUID.randomUUID();
        byte[] fileBytes = "hello file contents".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        String crlf = "\r\n";
        body.write(("--" + boundary + crlf
                + "Content-Disposition: form-data; name=\"description\"" + crlf + crlf
                + "a test upload" + crlf).getBytes(StandardCharsets.UTF_8));
        body.write(("--" + boundary + crlf
                + "Content-Disposition: form-data; name=\"file\"; filename=\"hello.txt\"" + crlf
                + "Content-Type: text/plain" + crlf + crlf).getBytes(StandardCharsets.UTF_8));
        body.write(fileBytes);
        body.write((crlf + "--" + boundary + "--" + crlf).getBytes(StandardCharsets.UTF_8));

        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(u("/upload"))
                    .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                    .POST(BodyPublishers.ofByteArray(body.toByteArray()))
                    .build();
            HttpResponse<String> r = client.send(request, BodyHandlers.ofString());
            Out.info("status=%d %s", r.statusCode(), r.body());
        }
    }

    // -------------------------------------------------------------------------------------- interceptors
    @Override
    public void interceptors() throws Exception {
        // No interceptor API. The usual pattern: route every call through your own decorator.
        try (HttpClient client = HttpClient.newHttpClient()) {
            String json = "{\"order\":42}";
            HttpResponse<String> r = sendLogged(client, HttpRequest.newBuilder(u("/echo"))
                    .header("Content-Type", "application/json"), json);
            Out.info("caller got: %s", r.body());
            Out.info("BodyPublisher is opaque: to log a request payload the decorator must be handed it separately");
        }
    }

    /** Hand-rolled "interceptor": adds headers, logs request + response payloads and timing. */
    private static HttpResponse<String> sendLogged(HttpClient client, HttpRequest.Builder builder, String body)
            throws IOException, InterruptedException {
        HttpRequest request = builder
                .header("X-Request-Id", UUID.randomUUID().toString().substring(0, 8))
                .POST(BodyPublishers.ofString(body))
                .build();
        Out.info("decorator > %s %s headers=%s body=%s", request.method(), request.uri().getPath(),
                request.headers().map().keySet(), body);
        long t0 = System.nanoTime();
        HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
        Out.info("decorator < %d in %d ms body=%s", response.statusCode(), (System.nanoTime() - t0) / 1_000_000,
                Out.oneLine(response.body()));
        return response;
    }

    // -------------------------------------------------------------------------------------- TLS
    @Override
    public void tls() throws Exception {
        URI info = env.https().resolve("/tlsinfo");
        try (HttpClient client = HttpClient.newHttpClient()) {
            Out.info("default JVM truststore      -> %s", attempt(client, info));
        }
        try (HttpClient client = HttpClient.newBuilder().sslContext(sslContext(false)).build()) {
            Out.info("custom truststore           -> %s", attempt(client, info));
        }
        try (HttpClient client = HttpClient.newBuilder().sslContext(sslContext(true)).build()) {
            Out.info("+ client cert (mTLS)        -> %s", attempt(client, info));
        }
        SSLParameters params = new SSLParameters(
                new String[]{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"}, new String[]{"TLSv1.2"});
        try (HttpClient client = HttpClient.newBuilder().sslContext(sslContext(false)).sslParameters(params).build()) {
            Out.info("pinned TLSv1.2 + one cipher -> %s", attempt(client, info));
        }
        try (HttpClient client = HttpClient.newBuilder().sslContext(sslContext(false)).build()) {
            Out.info("cert for wrong.example      -> %s", attempt(client, env.wrongHost().resolve("/tlsinfo")));
        }
        Out.info("no per-client HostnameVerifier; only JVM-wide -Djdk.internal.httpclient.disableHostnameVerification");
    }

    private static String attempt(HttpClient client, URI uri) throws InterruptedException {
        try {
            return client.send(HttpRequest.newBuilder(uri).build(), BodyHandlers.ofString()).body();
        } catch (IOException e) {
            return "FAILED " + e.getClass().getSimpleName() + ": " + Out.oneLine(String.valueOf(e.getMessage()));
        }
    }

    /** Plain JSSE: load keystores, build Trust/KeyManagerFactory, init SSLContext. */
    static SSLContext sslContext(boolean withClientCert) throws Exception {
        KeyStore trust = KeyStore.getInstance("PKCS12");
        try (InputStream in = TestEnv.tls("truststore.p12")) {
            trust.load(in, TLS_PASSWORD);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trust);
        KeyManager[] keyManagers = null;
        if (withClientCert) {
            KeyStore identity = KeyStore.getInstance("PKCS12");
            try (InputStream in = TestEnv.tls("client.p12")) {
                identity.load(in, TLS_PASSWORD);
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(identity, TLS_PASSWORD);
            keyManagers = kmf.getKeyManagers();
        }
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(keyManagers, tmf.getTrustManagers(), null);
        return ctx;
    }

    // -------------------------------------------------------------------------------------- auth
    @Override
    public void authentication() throws Exception {
        Authenticator authenticator = new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(LocalTestServer.USER, LocalTestServer.PASSWORD.toCharArray());
            }
        };
        try (HttpClient client = HttpClient.newBuilder().authenticator(authenticator).build()) {
            HttpResponse<String> basic = client.send(get("/secure"), BodyHandlers.ofString());
            Out.info("Basic  via Authenticator   -> %d %s", basic.statusCode(), basic.body());

            HttpResponse<String> digest = client.send(get("/digest"), BodyHandlers.ofString());
            Out.info("Digest via Authenticator   -> %d %s (Authenticator only handles Basic)", digest.statusCode(), digest.body());

            HttpResponse<String> stripped = client.send(HttpRequest.newBuilder(u("/bearer"))
                    .header("Authorization", "Bearer " + LocalTestServer.BEARER_TOKEN).build(), BodyHandlers.ofString());
            Out.info("Bearer header + Authenticator -> %d (GOTCHA: an Authenticator strips your own Authorization header)", stripped.statusCode());
        }
        try (HttpClient client = HttpClient.newHttpClient()) { // no Authenticator: manual headers survive
            HttpResponse<String> manual = digestByHand(client, "/digest");
            Out.info("Digest computed by hand    -> %d %s (~20 lines of RFC 7616 code)", manual.statusCode(), manual.body());

            HttpResponse<String> bearer = client.send(HttpRequest.newBuilder(u("/bearer"))
                    .header("Authorization", "Bearer " + LocalTestServer.BEARER_TOKEN).build(), BodyHandlers.ofString());
            Out.info("Bearer via header          -> %d %s", bearer.statusCode(), bearer.body());
        }
        Out.info("NTLM / Kerberos (SPNEGO): not supported by java.net.http (only legacy HttpURLConnection has them)");
    }

    private HttpResponse<String> digestByHand(HttpClient client, String path) throws Exception {
        HttpResponse<String> challenge = client.send(get(path), BodyHandlers.ofString());
        Map<String, String> p = LocalTestServer.parseAuthParams(
                challenge.headers().firstValue("WWW-Authenticate").orElseThrow().substring("Digest ".length()));
        String cnonce = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String nc = "00000001";
        String ha1 = md5(LocalTestServer.USER + ":" + p.get("realm") + ":" + LocalTestServer.PASSWORD);
        String ha2 = md5("GET:" + path);
        String response = md5(ha1 + ":" + p.get("nonce") + ":" + nc + ":" + cnonce + ":auth:" + ha2);
        String header = "Digest username=\"%s\", realm=\"%s\", nonce=\"%s\", uri=\"%s\", qop=auth, nc=%s, cnonce=\"%s\", response=\"%s\", opaque=\"%s\""
                .formatted(LocalTestServer.USER, p.get("realm"), p.get("nonce"), path, nc, cnonce, response, p.get("opaque"));
        return client.send(HttpRequest.newBuilder(u(path)).header("Authorization", header).build(), BodyHandlers.ofString());
    }

    private static String md5(String s) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(s.getBytes(StandardCharsets.UTF_8)));
    }

    // -------------------------------------------------------------------------------------- cookies
    @Override
    public void cookies() throws Exception {
        CookieManager cookieManager = new CookieManager(null, CookiePolicy.ACCEPT_ALL);
        try (HttpClient client = HttpClient.newBuilder().cookieHandler(cookieManager).build()) {
            client.send(get("/cookie/set"), BodyHandlers.discarding());
            Out.info("/cookie/check        sends %s", client.send(get("/cookie/check"), BodyHandlers.ofString()).body());
            Out.info("/cookie/admin/check  sends %s", client.send(get("/cookie/admin/check"), BodyHandlers.ofString()).body());
            Thread.sleep(1500);
            Out.info("after 1.5 s (temp Max-Age=1) %s", client.send(get("/cookie/check"), BodyHandlers.ofString()).body());
            Out.info("store: %s (one CookieHandler per client)", cookieManager.getCookieStore().getCookies());
        }
    }

    // -------------------------------------------------------------------------------------- redirects
    @Override
    public void redirects() throws Exception {
        try (HttpClient noFollow = HttpClient.newHttpClient()) { // default policy: Redirect.NEVER
            HttpResponse<String> r = noFollow.send(get("/redirect"), BodyHandlers.ofString());
            Out.info("default NEVER      -> %d Location=%s", r.statusCode(), r.headers().firstValue("Location").orElse("-"));
        }
        try (HttpClient follow = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build()) {
            for (int code : new int[]{301, 302, 303, 307, 308}) {
                HttpResponse<String> r = follow.send(HttpRequest.newBuilder(u("/redirect/" + code))
                        .POST(BodyPublishers.ofString("payload")).build(), BodyHandlers.ofString());
                Out.info("POST -> %d -> %d  %s", code, r.statusCode(), r.body());
            }
            try {
                HttpResponse<String> loop = follow.send(get("/redirect/loop"), BodyHandlers.ofString());
                Out.info("redirect loop      -> stopped, returned %d after the limit (-Djdk.httpclient.redirects.retrylimit)", loop.statusCode());
            } catch (IOException e) {
                Out.info("redirect loop      -> %s: %s", e.getClass().getSimpleName(), e.getMessage());
            }
            try {
                follow.send(get("/redirect/offsite"), BodyHandlers.ofString());
            } catch (IOException e) {
                Out.info("offsite redirect   -> followed blindly to example.invalid (%s); no hook to veto it", e.getClass().getSimpleName());
            }
        }
        Out.info("policies: NEVER | NORMAL (not https->http) | ALWAYS. Custom rules = NEVER + follow Location yourself.");
    }

    // -------------------------------------------------------------------------------------- proxy
    @Override
    public void proxy() throws Exception {
        env.proxy().drain();
        try (HttpClient client = HttpClient.newBuilder().proxy(ProxySelector.of(env.httpProxy())).build()) {
            String body = client.send(get("/hello"), BodyHandlers.ofString()).body();
            Out.info("HTTP proxy, http://   -> %s | proxy saw %s", body, env.proxy().drain());
        }
        try (HttpClient client = HttpClient.newBuilder().proxy(ProxySelector.of(env.httpProxy()))
                .sslContext(sslContext(false)).build()) {
            String body = client.send(HttpRequest.newBuilder(env.https().resolve("/hello")).build(), BodyHandlers.ofString()).body();
            Out.info("HTTP proxy, https://  -> %s | proxy saw %s", body, env.proxy().drain());
        }
        try (HttpClient client = HttpClient.newBuilder().proxy(selector(uri ->
                new Proxy(Proxy.Type.SOCKS, env.socksProxy()))).build()) {
            String result;
            try {
                result = client.send(get("/hello"), BodyHandlers.ofString()).body();
            } catch (IOException e) {
                result = "FAILED " + e;
            }
            List<String> seen = env.proxy().drain();
            Out.info("SOCKS proxy           -> %s | proxy saw %s%s", result, seen,
                    seen.isEmpty() ? " => SOCKS ignored, request went DIRECT" : "");
        }
        // Routing rule: only the HTTPS service goes through the proxy, everything else direct.
        int httpsPort = env.https().getPort();
        try (HttpClient client = HttpClient.newBuilder().sslContext(sslContext(false)).proxy(selector(uri -> uri.getPort() == httpsPort
                ? new Proxy(Proxy.Type.HTTP, env.httpProxy()) : Proxy.NO_PROXY)).build()) {
            client.send(get("/hello"), BodyHandlers.discarding());
            client.send(HttpRequest.newBuilder(env.https().resolve("/hello")).build(), BodyHandlers.discarding());
            Out.info("ProxySelector rule    -> http + https sent, proxy saw %s", env.proxy().drain());
        }
        Out.info("proxy auth: Authenticator (Basic), but Basic over CONNECT is disabled by default (jdk.http.auth.tunneling.disabledSchemes)");
    }

    private static ProxySelector selector(java.util.function.Function<URI, Proxy> rule) {
        return new ProxySelector() {
            @Override public List<Proxy> select(URI uri) { return List.of(rule.apply(uri)); }
            @Override public void connectFailed(URI uri, SocketAddress sa, IOException ioe) { }
        };
    }

    // -------------------------------------------------------------------------------------- timeouts & retries
    @Override
    public void timeouts() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))   // client-wide: TCP connect only
                .build()) {
            HttpRequest request = HttpRequest.newBuilder(u("/slow?ms=2000"))
                    .timeout(Duration.ofMillis(500))     // per request: until response headers arrive
                    .build();
            long t0 = System.nanoTime();
            try {
                client.send(request, BodyHandlers.ofString());
                Out.info("unexpected: no timeout");
            } catch (HttpTimeoutException e) {
                Out.info("HttpTimeoutException after %d ms: %s", (System.nanoTime() - t0) / 1_000_000, e.getMessage());
            }
            Out.info("knobs available: connectTimeout (client), timeout (request). No separate socket/read idle timeout.");
        }
    }

    @Override
    public void retries() throws Exception {
        // No built-in retry for HTTP status codes or I/O errors; you write the loop (or use Resilience4j/Failsafe).
        try (HttpClient client = HttpClient.newHttpClient()) {
            String dropKey = "jdk-raw-" + UUID.randomUUID();
            try {
                String body = client.send(get("/drop?fails=1&key=" + dropKey), BodyHandlers.ofString()).body();
                Out.info("plain send(), dropped once       -> %s: built-in, silent single retry of idempotent requests", body);
            } catch (IOException e) {
                Out.info("plain send(), dropped once       -> %s (no retry)", e.getClass().getSimpleName());
            }
            try {
                client.send(get("/drop?fails=2&key=" + dropKey + "-2"), BodyHandlers.ofString());
            } catch (IOException e) {
                Out.info("plain send(), dropped twice      -> %s: that one retry is all you get; not configurable", e.getClass().getSimpleName());
            }
            Out.info("hand-written loop, 503 twice     -> %s", withRetries(client, get("/flaky?fails=2&key=jdk-" + UUID.randomUUID())));
            Out.info("hand-written loop, dropped once  -> %s", withRetries(client, get("/drop?fails=1&key=jdk-" + UUID.randomUUID())));
        }
    }

    /** Retries 429/503 and I/O failures with exponential back-off. */
    private static String withRetries(HttpClient client, HttpRequest request) throws InterruptedException {
        List<String> trail = new ArrayList<>();
        for (int attempt = 1; attempt <= 4; attempt++) {
            try {
                HttpResponse<String> r = client.send(request, BodyHandlers.ofString());
                if (r.statusCode() != 503 && r.statusCode() != 429) {
                    trail.add(r.statusCode() + " " + r.body());
                    break;
                }
                trail.add(String.valueOf(r.statusCode()));
            } catch (IOException e) {
                trail.add(e.getClass().getSimpleName());
            }
            Thread.sleep(100L << (attempt - 1));
        }
        return String.join(" -> ", trail);
    }

    // -------------------------------------------------------------------------------------- caching
    @Override
    public void caching() throws Exception {
        // No HTTP cache. Every call goes to the server; conditional requests are on you.
        try (HttpClient client = HttpClient.newHttpClient()) {
            String key = "jdk-" + UUID.randomUUID();
            for (int i = 0; i < 3; i++) client.send(get("/cache/max-age/" + key), BodyHandlers.discarding());
            Out.info("3 GETs of a max-age=60 resource  -> %s", client.send(get("/cache/stats/" + key), BodyHandlers.ofString()).body());

            // Hand-rolled ETag revalidation:
            String etagKey = "jdk-etag-" + UUID.randomUUID();
            HttpResponse<String> first = client.send(get("/cache/etag/" + etagKey), BodyHandlers.ofString());
            String etag = first.headers().firstValue("ETag").orElseThrow();
            String cachedBody = first.body();
            for (int i = 0; i < 2; i++) {
                HttpResponse<String> r = client.send(HttpRequest.newBuilder(u("/cache/etag/" + etagKey))
                        .header("If-None-Match", etag).build(), BodyHandlers.ofString());
                if (r.statusCode() == 304) Out.info("manual If-None-Match -> 304, reuse my copy: %s", cachedBody);
            }
            Out.info("3 GETs with manual ETag handling -> %s", client.send(get("/cache/stats/" + etagKey), BodyHandlers.ofString()).body());
        }
    }

    // -------------------------------------------------------------------------------------- errors
    @Override
    public void errorHandling() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> r = client.send(get("/status/404"), BodyHandlers.ofString());
            Out.info("4xx/5xx are NOT exceptions: status=%d body=%s", r.statusCode(), r.body());
            try {
                client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:1/")).build(), BodyHandlers.ofString());
            } catch (ConnectException e) {
                Out.info("transport failure -> %s", e.getClass().getName());
            }
        }
    }

    // -------------------------------------------------------------------------------------- bench
    @Override
    public long[] benchmark(int requests) throws Exception {
        try (HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            HttpRequest req = get("/conn");
            for (int i = 0; i < 200; i++) client.send(req, BodyHandlers.ofString()); // warm-up
            CompletableFuture.allOf(IntStream.range(0, 200)
                    .mapToObj(i -> client.sendAsync(req, BodyHandlers.ofString()))
                    .toArray(CompletableFuture[]::new)).join(); // async warm-up

            long t0 = System.nanoTime();
            for (int i = 0; i < requests; i++) client.send(req, BodyHandlers.ofString());
            long seq = (System.nanoTime() - t0) / 1_000_000;

            Set<String> ports = ConcurrentHashMap.newKeySet();
            t0 = System.nanoTime();
            CompletableFuture.allOf(IntStream.range(0, requests)
                    .mapToObj(i -> client.sendAsync(req, BodyHandlers.ofString()).thenAccept(r -> ports.add(r.body())))
                    .toArray(CompletableFuture[]::new)).join();
            long par = (System.nanoTime() - t0) / 1_000_000;
            return new long[]{seq, par, ports.size()};
        }
    }
}
