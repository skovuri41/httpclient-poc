package poc.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;

import static poc.TestEnv.TLS_PASSWORD;
import static poc.TestEnv.tls;

/**
 * Embedded HTTP/1.1 servers (JDK built-in com.sun.net.httpserver) so every demo runs offline and deterministically.
 * <ul>
 *   <li>{@link #baseUri()}      plain HTTP, all endpoints below</li>
 *   <li>{@link #httpsUri()}     HTTPS with the test-CA cert; asks for (but does not require) a client cert</li>
 *   <li>{@link #wrongHostUri()} HTTPS whose cert names "wrong.example", for hostname-verification demos</li>
 * </ul>
 * Each endpoint exists to exercise one client capability.
 */
public final class LocalTestServer implements AutoCloseable {

    static {
        // Without TCP_NODELAY the built-in server's separate header/body writes hit Nagle + delayed-ACK,
        // adding ~40 ms to some clients' keep-alive requests and skewing the benchmark.
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    public static final String USER = "user";
    public static final String PASSWORD = "pass";
    public static final String BEARER_TOKEN = "s3cr3t-token";
    private static final String REALM = "poc";

    private final HttpServer http;
    private final HttpsServer https;
    private final HttpsServer wrongHost;
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    private final Map<String, int[]> cacheStats = new ConcurrentHashMap<>(); // key -> {200s, 304s}
    private final Set<String> digestNonces = ConcurrentHashMap.newKeySet();

    public LocalTestServer() throws Exception {
        InetSocketAddress loopback = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
        http = HttpServer.create(loopback, 0);
        https = HttpsServer.create(loopback, 0);
        https.setHttpsConfigurator(configurator(sslContext("server.p12")));
        wrongHost = HttpsServer.create(loopback, 0);
        wrongHost.setHttpsConfigurator(configurator(sslContext("wronghost.p12")));

        route("/hello", ex -> text(ex, 200, "Hello from local server (" + ex.getRequestMethod() + ")"));
        // Returns the client's ephemeral port => distinct values == distinct TCP connections used.
        route("/conn", ex -> {
            sleepQuietly(Long.parseLong(query(ex).getOrDefault("ms", "0")));
            text(ex, 200, String.valueOf(ex.getRemoteAddress().getPort()));
        });
        route("/echo", this::echo);
        route("/headers", ex -> text(ex, 200, headersAsText(ex)));
        route("/slow", ex -> {
            long ms = Long.parseLong(query(ex).getOrDefault("ms", "1000"));
            sleepQuietly(ms);
            text(ex, 200, "slept " + ms + "ms");
        });
        route("/redirect", this::redirect);
        route("/flaky", this::flaky);
        route("/drop", this::drop);
        route("/cookie", this::cookie);
        route("/secure", this::basicAuth);
        route("/digest", this::digestAuth);
        route("/bearer", this::bearerAuth);
        route("/gzip", ex -> compressed(ex, "gzip"));
        route("/deflate", ex -> compressed(ex, "deflate"));
        route("/stream", this::stream);
        route("/sink", this::sink);
        route("/upload", this::upload);
        route("/cache", this::cache);
        route("/tlsinfo", this::tlsInfo);
        route("/status", ex -> {
            String path = ex.getRequestURI().getPath();
            int code = Integer.parseInt(path.substring(path.lastIndexOf('/') + 1));
            text(ex, code, "you asked for " + code);
        });

        for (HttpServer s : List.of(http, https, wrongHost)) {
            s.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            s.start();
        }
    }

    public URI baseUri() {
        return URI.create("http://127.0.0.1:" + http.getAddress().getPort());
    }

    public URI httpsUri() {
        return URI.create("https://127.0.0.1:" + https.getAddress().getPort());
    }

    public URI wrongHostUri() {
        return URI.create("https://127.0.0.1:" + wrongHost.getAddress().getPort());
    }

    @Override
    public void close() {
        http.stop(0);
        https.stop(0);
        wrongHost.stop(0);
    }

    // ---------------------------------------------------------------- handlers

    private void echo(HttpExchange ex) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String ct = ex.getRequestHeaders().getFirst("Content-Type");
        String rid = ex.getRequestHeaders().getFirst("X-Request-Id");
        text(ex, 200, "method=" + ex.getRequestMethod() + " content-type=" + ct + " body=" + body
                + (rid == null ? "" : " x-request-id=" + rid));
    }

    /**
     * /redirect -> /hello ; /redirect/{301|302|303|307|308} -> /echo ; /redirect/offsite -> another host ;
     * /redirect/loop -> itself.
     */
    private void redirect(HttpExchange ex) throws IOException {
        ex.getRequestBody().readAllBytes();
        String tail = ex.getRequestURI().getPath().replaceFirst("^/redirect/?", "");
        int code = 302;
        String location = "/hello";
        switch (tail) {
            case "" -> { }
            case "offsite" -> location = "http://example.invalid/hello";
            case "loop" -> location = "/redirect/loop";
            default -> {
                code = Integer.parseInt(tail);
                location = "/echo";
            }
        }
        ex.getResponseHeaders().add("Location", location);
        text(ex, code, "moved");
    }

    /** Fails with 503 for the first {@code fails} calls of a given {@code key}, then succeeds. */
    private void flaky(HttpExchange ex) throws IOException {
        Map<String, String> q = query(ex);
        int attempt = attempts.computeIfAbsent(q.getOrDefault("key", "default"), k -> new AtomicInteger()).incrementAndGet();
        if (attempt <= Integer.parseInt(q.getOrDefault("fails", "2"))) {
            text(ex, 503, "attempt " + attempt + " failed");
        } else {
            text(ex, 200, "succeeded on attempt " + attempt);
        }
    }

    /** Closes the TCP connection without any response for the first {@code fails} calls: an I/O failure. */
    private void drop(HttpExchange ex) throws IOException {
        Map<String, String> q = query(ex);
        int attempt = attempts.computeIfAbsent(q.getOrDefault("key", "default"), k -> new AtomicInteger()).incrementAndGet();
        if (attempt <= Integer.parseInt(q.getOrDefault("fails", "1"))) {
            throw new IOException("drop connection"); // route() closes the exchange before headers => socket closed
        }
        text(ex, 200, "succeeded on attempt " + attempt);
    }

    /**
     * /cookie/set         sets session (Path=/), admin (Path=/cookie/admin), temp (Max-Age=1)
     * /cookie/check       reports the Cookie header received
     * /cookie/admin/check same, but under the admin path
     */
    private void cookie(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if (path.equals("/cookie/set")) {
            ex.getResponseHeaders().add("Set-Cookie", "session=abc123; Path=/; HttpOnly");
            ex.getResponseHeaders().add("Set-Cookie", "admin=xyz; Path=/cookie/admin");
            ex.getResponseHeaders().add("Set-Cookie", "temp=1; Path=/; Max-Age=1");
            text(ex, 200, "cookies set");
        } else {
            String cookie = ex.getRequestHeaders().getFirst("Cookie");
            text(ex, 200, "Cookie: " + (cookie == null ? "<none>" : cookie));
        }
    }

    private void basicAuth(HttpExchange ex) throws IOException {
        String expected = "Basic " + Base64.getEncoder()
                .encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        if (expected.equals(ex.getRequestHeaders().getFirst("Authorization"))) {
            text(ex, 200, "welcome, " + USER + " (Basic)");
        } else {
            ex.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"" + REALM + "\"");
            text(ex, 401, "unauthorized");
        }
    }

    private void bearerAuth(HttpExchange ex) throws IOException {
        if (("Bearer " + BEARER_TOKEN).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
            text(ex, 200, "welcome, token holder (Bearer)");
        } else {
            ex.getResponseHeaders().add("WWW-Authenticate", "Bearer realm=\"" + REALM + "\"");
            text(ex, 401, "unauthorized");
        }
    }

    /** RFC 7616 Digest, MD5, qop=auth. */
    private void digestAuth(HttpExchange ex) throws IOException {
        String auth = ex.getRequestHeaders().getFirst("Authorization");
        if (auth != null && auth.startsWith("Digest ")) {
            Map<String, String> p = parseAuthParams(auth.substring(7));
            String ha1 = md5(USER + ":" + REALM + ":" + PASSWORD);
            String ha2 = md5(ex.getRequestMethod() + ":" + p.get("uri"));
            String expected = md5(ha1 + ":" + p.get("nonce") + ":" + p.get("nc") + ":" + p.get("cnonce") + ":" + p.get("qop") + ":" + ha2);
            if (USER.equals(p.get("username")) && digestNonces.contains(p.get("nonce")) && expected.equals(p.get("response"))) {
                text(ex, 200, "welcome, " + USER + " (Digest)");
                return;
            }
        }
        String nonce = UUID.randomUUID().toString().replace("-", "");
        digestNonces.add(nonce);
        ex.getResponseHeaders().add("WWW-Authenticate",
                "Digest realm=\"" + REALM + "\", qop=\"auth\", algorithm=MD5, nonce=\"" + nonce + "\", opaque=\"poc\"");
        text(ex, 401, "unauthorized");
    }

    /** Serves 9000 bytes, encoded only if the client's Accept-Encoding allows {@code encoding}. */
    private void compressed(HttpExchange ex, String encoding) throws IOException {
        byte[] plain = "The quick brown fox jumps over the lazy dog. ".repeat(200).getBytes(StandardCharsets.UTF_8);
        String accept = ex.getRequestHeaders().getFirst("Accept-Encoding");
        ex.getResponseHeaders().add("X-Original-Length", String.valueOf(plain.length));
        if (accept != null && accept.contains(encoding)) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (OutputStream z = encoding.equals("gzip") ? new GZIPOutputStream(bos) : new DeflaterOutputStream(bos)) {
                z.write(plain);
            }
            byte[] encoded = bos.toByteArray();
            ex.getResponseHeaders().add("Content-Encoding", encoding);
            ex.getResponseHeaders().add("X-Wire-Length", String.valueOf(encoded.length));
            send(ex, 200, "text/plain", encoded);
        } else {
            ex.getResponseHeaders().add("X-Wire-Length", String.valueOf(plain.length));
            send(ex, 200, "text/plain", plain);
        }
    }

    /** Chunked response: one line every 200 ms, so clients can show incremental reads. */
    private void stream(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().add("Content-Type", "text/plain");
        ex.sendResponseHeaders(200, 0); // 0 => chunked transfer encoding
        try (OutputStream os = ex.getResponseBody()) {
            for (int i = 1; i <= 5; i++) {
                os.write(("event-" + i + "\n").getBytes(StandardCharsets.UTF_8));
                os.flush();
                Thread.sleep(200);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Counts request-body bytes without storing them: for streaming uploads. */
    private void sink(HttpExchange ex) throws IOException {
        long total = 0;
        byte[] buf = new byte[64 * 1024];
        try (InputStream in = ex.getRequestBody()) {
            for (int n; (n = in.read(buf)) != -1; ) total += n;
        }
        String te = ex.getRequestHeaders().getFirst("Transfer-Encoding");
        String cl = ex.getRequestHeaders().getFirst("Content-Length");
        text(ex, 200, "server received " + total + " bytes (" + (te != null ? "Transfer-Encoding: " + te : "Content-Length: " + cl) + ")");
    }

    private void upload(HttpExchange ex) throws IOException {
        String ct = ex.getRequestHeaders().getFirst("Content-Type");
        byte[] body = ex.getRequestBody().readAllBytes();
        String asText = new String(body, StandardCharsets.ISO_8859_1);
        List<String> names = new ArrayList<>();
        Matcher m = Pattern.compile("Content-Disposition: form-data; name=\"([^\"]+)\"(; filename=\"([^\"]+)\")?")
                .matcher(asText);
        while (m.find()) {
            names.add(m.group(3) == null ? m.group(1) : m.group(1) + "(file " + m.group(3) + ")");
        }
        String shortCt = ct == null ? "<none>" : ct.replaceAll("boundary=.*", "boundary=...");
        text(ex, 200, "received " + body.length + " bytes, content-type=" + shortCt + ", parts=" + names);
    }

    /**
     * /cache/max-age/K  fresh for 60 s (Cache-Control: max-age=60)
     * /cache/etag/K     must revalidate every time (no-cache + ETag); answers 304 when If-None-Match matches
     * /cache/stats/K    how many full (200) and not-modified (304) responses the server produced
     * The key is in the path, not a query string: caches won't store query-string URLs without explicit freshness.
     */
    private void cache(HttpExchange ex) throws IOException {
        String[] parts = ex.getRequestURI().getPath().split("/"); // "", "cache", kind, key
        String kind = parts.length > 2 ? parts[2] : "";
        String key = parts.length > 3 ? parts[3] : "default";
        int[] stats = cacheStats.computeIfAbsent(key, k -> new int[2]);
        String etag = "\"v1-" + Integer.toHexString(key.hashCode()) + "\"";
        switch (kind) {
            case "stats" -> text(ex, 200, "server produced 200s=" + stats[0] + " 304s=" + stats[1]);
            case "max-age" -> {
                stats[0]++;
                ex.getResponseHeaders().add("Cache-Control", "public, max-age=60");
                ex.getResponseHeaders().add("ETag", etag);
                text(ex, 200, "rendered by server, render #" + stats[0]);
            }
            case "etag" -> {
                ex.getResponseHeaders().add("Cache-Control", "no-cache"); // may store, must revalidate before every use
                ex.getResponseHeaders().add("ETag", etag);
                if (etag.equals(ex.getRequestHeaders().getFirst("If-None-Match"))) {
                    stats[1]++;
                    ex.sendResponseHeaders(304, -1);
                } else {
                    stats[0]++;
                    text(ex, 200, "rendered by server, render #" + stats[0]);
                }
            }
            default -> text(ex, 404, "unknown cache endpoint");
        }
    }

    /** Reports the negotiated TLS parameters and the client certificate, if one was presented. */
    private void tlsInfo(HttpExchange ex) throws IOException {
        if (!(ex instanceof HttpsExchange hx)) {
            text(ex, 400, "not TLS");
            return;
        }
        SSLSession s = hx.getSSLSession();
        String client;
        try {
            client = s.getPeerPrincipal().getName();
        } catch (SSLPeerUnverifiedException e) {
            client = "none";
        }
        text(ex, 200, "tls=" + s.getProtocol() + " cipher=" + s.getCipherSuite() + " clientCert=" + client);
    }

    // ---------------------------------------------------------------- TLS setup

    /** Server identity from {@code keystore}; trusts the test CA for optional client certificates. */
    private static SSLContext sslContext(String keystore) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = tls(keystore)) {
            ks.load(in, TLS_PASSWORD);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, TLS_PASSWORD);
        KeyStore ts = KeyStore.getInstance("PKCS12");
        try (InputStream in = tls("truststore.p12")) {
            ts.load(in, TLS_PASSWORD);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return ctx;
    }

    private static HttpsConfigurator configurator(SSLContext ctx) {
        return new HttpsConfigurator(ctx) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters p = getSSLContext().getDefaultSSLParameters();
                p.setWantClientAuth(true); // ask for a client cert (mTLS) but allow anonymous clients
                params.setSSLParameters(p);
            }
        };
    }

    // ---------------------------------------------------------------- helpers

    /** Registers the handler on all three servers. */
    private void route(String path, HttpHandler handler) {
        HttpHandler safe = ex -> {
            try (ex) {
                handler.handle(ex);
            } catch (Exception e) {
                // Client may have hung up (e.g. timeout demo), or /drop wants the socket closed.
            }
        };
        http.createContext(path, safe);
        https.createContext(path, safe);
        wrongHost.createContext(path, safe);
    }

    private static void sleepQuietly(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String md5(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Parses {@code a="x", b=y} auth parameters. */
    public static Map<String, String> parseAuthParams(String s) {
        Map<String, String> out = new TreeMap<>();
        Matcher m = Pattern.compile("(\\w+)=(?:\"([^\"]*)\"|([^,\\s]*))").matcher(s);
        while (m.find()) out.put(m.group(1), m.group(2) != null ? m.group(2) : m.group(3));
        return out;
    }

    private static String headersAsText(HttpExchange ex) {
        Map<String, List<String>> sorted = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        sorted.putAll(ex.getRequestHeaders());
        StringBuilder sb = new StringBuilder();
        sorted.forEach((k, v) -> sb.append(k).append(": ").append(String.join(",", v)).append('\n'));
        return sb.toString();
    }

    private static Map<String, String> query(HttpExchange ex) {
        Map<String, String> out = new TreeMap<>();
        String q = ex.getRequestURI().getQuery();
        if (q != null) {
            for (String kv : q.split("&")) {
                int i = kv.indexOf('=');
                if (i > 0) out.put(kv.substring(0, i), kv.substring(i + 1));
            }
        }
        return out;
    }

    private static void text(HttpExchange ex, int code, String body) throws IOException {
        send(ex, code, "text/plain; charset=utf-8", body.getBytes(StandardCharsets.UTF_8));
    }

    private static void send(HttpExchange ex, int code, String contentType, byte[] body) throws IOException {
        ex.getResponseHeaders().add("Content-Type", contentType);
        ex.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        }
    }
}
