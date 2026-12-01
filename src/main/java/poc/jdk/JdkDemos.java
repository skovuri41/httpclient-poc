package poc.jdk;

import poc.ClientDemos;
import poc.Out;
import poc.server.LocalTestServer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Authenticator;
import java.net.ConnectException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.PasswordAuthentication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

/**
 * Every scenario implemented with {@code java.net.http.HttpClient} (JDK 11+, AutoCloseable since 21).
 * Zero dependencies. Where the JDK has no built-in feature, the code shows the manual workaround.
 */
public final class JdkDemos implements ClientDemos {

    private final URI base;

    public JdkDemos(URI base) {
        this.base = base;
    }

    @Override
    public String name() {
        return "JDK HttpClient";
    }

    private URI u(String path) {
        return base.resolve(path);
    }

    // 1 ------------------------------------------------------------------------------------------
    @Override
    public void simpleGet() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(u("/hello")).GET().build();
            HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
            Out.info("status=%d version=%s body=%s", response.statusCode(), response.version(), response.body());
            Out.info("note: default version is HTTP_2; over plain http it falls back to %s", response.version());
        }
    }

    // 2 ------------------------------------------------------------------------------------------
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

    // 3 ------------------------------------------------------------------------------------------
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

    // 4 ------------------------------------------------------------------------------------------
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

    // 5 ------------------------------------------------------------------------------------------
    @Override
    public void redirects() throws Exception {
        try (HttpClient noFollow = HttpClient.newHttpClient()) { // default policy: Redirect.NEVER
            HttpResponse<String> r = noFollow.send(HttpRequest.newBuilder(u("/redirect")).build(), BodyHandlers.ofString());
            Out.info("default (NEVER)  -> status=%d Location=%s", r.statusCode(), r.headers().firstValue("Location").orElse("-"));
        }
        try (HttpClient follow = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build()) {
            HttpResponse<String> r = follow.send(HttpRequest.newBuilder(u("/redirect")).build(), BodyHandlers.ofString());
            Out.info("Redirect.NORMAL  -> status=%d finalUri=%s previous=%s", r.statusCode(), r.uri().getPath(),
                    r.previousResponse().map(p -> p.statusCode() + " " + p.uri().getPath()).orElse("-"));
        }
    }

    // 6 ------------------------------------------------------------------------------------------
    @Override
    public void retries() throws Exception {
        // No built-in retry for HTTP status codes; you write the loop (or bring a library like Resilience4j).
        String key = "jdk-" + UUID.randomUUID();
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(u("/flaky?fails=2&key=" + key)).build();
            HttpResponse<String> response = null;
            int maxAttempts = 4;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                response = client.send(request, BodyHandlers.ofString());
                if (response.statusCode() != 503 && response.statusCode() != 429) break;
                Out.info("attempt %d -> %d, backing off", attempt, response.statusCode());
                Thread.sleep(200L * attempt);
            }
            Out.info("final status=%d body=%s (hand-written retry loop)", response.statusCode(), response.body());
        }
    }

    // 7 ------------------------------------------------------------------------------------------
    @Override
    public void cookies() throws Exception {
        CookieManager cookieManager = new CookieManager(null, CookiePolicy.ACCEPT_ALL);
        try (HttpClient client = HttpClient.newBuilder().cookieHandler(cookieManager).build()) {
            client.send(HttpRequest.newBuilder(u("/cookie/set")).build(), BodyHandlers.discarding());
            HttpResponse<String> r = client.send(HttpRequest.newBuilder(u("/cookie/check")).build(), BodyHandlers.ofString());
            Out.info("%s", r.body());
            Out.info("cookie store: %s", cookieManager.getCookieStore().getCookies());
        }
    }

    // 8 ------------------------------------------------------------------------------------------
    @Override
    public void basicAuth() throws Exception {
        // Option A: java.net.Authenticator (challenge/response: first request gets 401, then retried).
        Authenticator authenticator = new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(LocalTestServer.USER, LocalTestServer.PASSWORD.toCharArray());
            }
        };
        try (HttpClient client = HttpClient.newBuilder().authenticator(authenticator).build()) {
            HttpResponse<String> r = client.send(HttpRequest.newBuilder(u("/secure")).build(), BodyHandlers.ofString());
            Out.info("Authenticator      -> status=%d body=%s", r.statusCode(), r.body());
        }
        // Option B: preemptive header (one round trip, works for any scheme e.g. Bearer tokens).
        try (HttpClient client = HttpClient.newHttpClient()) {
            String token = java.util.Base64.getEncoder().encodeToString(
                    (LocalTestServer.USER + ":" + LocalTestServer.PASSWORD).getBytes(StandardCharsets.UTF_8));
            HttpResponse<String> r = client.send(HttpRequest.newBuilder(u("/secure"))
                    .header("Authorization", "Basic " + token).build(), BodyHandlers.ofString());
            Out.info("preemptive header  -> status=%d body=%s", r.statusCode(), r.body());
        }
        Out.info("JDK Authenticator supports Basic only (no Digest/NTLM/Kerberos).");
    }

    // 9 ------------------------------------------------------------------------------------------
    @Override
    public void interceptors() throws Exception {
        // No interceptor API. The usual pattern: wrap send() in your own decorator.
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> r = sendWithCommonHeaders(client, HttpRequest.newBuilder(u("/headers")));
            String seen = r.body().lines().filter(l -> l.startsWith("X-")).reduce((a, b) -> a + " ; " + b).orElse("");
            Out.info("server saw: %s", seen);
        }
    }

    /** Hand-rolled "interceptor": adds headers before, logs timing after. */
    private static HttpResponse<String> sendWithCommonHeaders(HttpClient client, HttpRequest.Builder builder)
            throws IOException, InterruptedException {
        HttpRequest request = builder
                .header("X-Request-Id", UUID.randomUUID().toString().substring(0, 8))
                .header("X-Client", "jdk-poc")
                .build();
        long t0 = System.nanoTime();
        HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
        Out.info("decorator: %s %s -> %d in %d ms", request.method(), request.uri().getPath(),
                response.statusCode(), (System.nanoTime() - t0) / 1_000_000);
        return response;
    }

    // 10 -----------------------------------------------------------------------------------------
    @Override
    public void streaming() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            long t0 = System.nanoTime();
            // BodyHandlers.ofLines() gives a lazy Stream<String> that yields lines as chunks arrive.
            HttpResponse<Stream<String>> r = client.send(HttpRequest.newBuilder(u("/stream")).build(), BodyHandlers.ofLines());
            try (Stream<String> lines = r.body()) {
                lines.forEach(line -> Out.info("+%4d ms  %s", (System.nanoTime() - t0) / 1_000_000, line));
            }
            Out.info("other handlers: ofInputStream(), ofPublisher() (reactive Flow), ofFile(), BodySubscribers.*");
        }
    }

    // 11 -----------------------------------------------------------------------------------------
    @Override
    public void compression() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            // Without asking, the server sends plain text: the JDK client never negotiates compression.
            HttpResponse<byte[]> plain = client.send(HttpRequest.newBuilder(u("/gzip")).build(), BodyHandlers.ofByteArray());
            Out.info("no Accept-Encoding   -> wire=%s bytes, body=%d bytes",
                    plain.headers().firstValue("X-Wire-Length").orElse("?"), plain.body().length);

            // Ask for gzip manually, then decompress manually.
            HttpResponse<byte[]> r = client.send(HttpRequest.newBuilder(u("/gzip"))
                    .header("Accept-Encoding", "gzip").build(), BodyHandlers.ofByteArray());
            byte[] body = r.body();
            if (r.headers().firstValue("Content-Encoding").orElse("").equalsIgnoreCase("gzip")) {
                try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(body))) {
                    body = in.readAllBytes();
                }
            }
            Out.info("manual gzip          -> wire=%s bytes, decoded=%d bytes (you write the GZIPInputStream)",
                    r.headers().firstValue("X-Wire-Length").orElse("?"), body.length);
        }
    }

    // 12 -----------------------------------------------------------------------------------------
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

    // 13 -----------------------------------------------------------------------------------------
    @Override
    public void connectionPooling() throws Exception {
        // Pool is internal. Only tunables are JVM-wide system properties set before first use:
        //   -Djdk.httpclient.connectionPoolSize=N   (idle pool size, 0 = unbounded)
        //   -Djdk.httpclient.keepalive.timeout=S
        // There is NO max-connections-per-host limit for HTTP/1.1.
        try (HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            Set<String> seqPorts = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 20; i++) {
                seqPorts.add(client.send(HttpRequest.newBuilder(u("/conn")).build(), BodyHandlers.ofString()).body());
            }
            Out.info("20 sequential requests used %d TCP connection(s) (keep-alive reuse)", seqPorts.size());

            Set<String> parPorts = ConcurrentHashMap.newKeySet();
            List<CompletableFuture<Void>> fs = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                fs.add(client.sendAsync(HttpRequest.newBuilder(u("/conn?ms=200")).build(), BodyHandlers.ofString())
                        .thenAccept(resp -> parPorts.add(resp.body())));
            }
            CompletableFuture.allOf(fs.toArray(CompletableFuture[]::new)).join();
            Out.info("20 concurrent requests used %d TCP connection(s) - no per-host cap you can configure", parPorts.size());
        }
    }

    // 14 -----------------------------------------------------------------------------------------
    @Override
    public void errorHandling() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> r = client.send(HttpRequest.newBuilder(u("/status/404")).build(), BodyHandlers.ofString());
            Out.info("4xx/5xx are NOT exceptions: status=%d body=%s", r.statusCode(), r.body());
            try {
                client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:1/")).build(), BodyHandlers.ofString());
            } catch (ConnectException e) {
                Out.info("transport failure -> %s", e.getClass().getName());
            }
        }
    }

    // bench --------------------------------------------------------------------------------------
    @Override
    public long[] benchmark(int requests) throws Exception {
        try (HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            HttpRequest req = HttpRequest.newBuilder(u("/conn")).build();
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
