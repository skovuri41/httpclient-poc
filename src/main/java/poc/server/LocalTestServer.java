package poc.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

/**
 * An embedded HTTP/1.1 server (JDK built-in com.sun.net.httpserver) so every demo runs
 * offline and deterministically. Each endpoint exists to exercise one client capability.
 */
public final class LocalTestServer implements AutoCloseable {

    static {
        // Without TCP_NODELAY the built-in server's separate header/body writes hit Nagle + delayed-ACK,
        // adding ~40 ms to some clients' keep-alive requests and skewing the benchmark.
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    public static final String USER = "user";
    public static final String PASSWORD = "pass";

    private final HttpServer server;
    private final Map<String, AtomicInteger> flakyAttempts = new ConcurrentHashMap<>();

    public LocalTestServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        route("/hello", ex -> text(ex, 200, "Hello from local server (" + ex.getRequestMethod() + ")"));
        // Returns the client's ephemeral port => distinct values == distinct TCP connections used.
        route("/conn", ex -> {
            sleepQuietly(Long.parseLong(query(ex).getOrDefault("ms", "0")));
            text(ex, 200, String.valueOf(ex.getRemoteAddress().getPort()));
        });
        route("/echo", this::echo);
        route("/headers", ex -> text(ex, 200, headersAsText(ex)));
        route("/slow", this::slow);
        route("/redirect", ex -> {
            ex.getResponseHeaders().add("Location", "/hello");
            text(ex, 302, "moved");
        });
        route("/flaky", this::flaky);
        route("/cookie/set", ex -> {
            ex.getResponseHeaders().add("Set-Cookie", "session=abc123; Path=/");
            text(ex, 200, "cookie set");
        });
        route("/cookie/check", ex -> {
            String cookie = ex.getRequestHeaders().getFirst("Cookie");
            text(ex, 200, "server saw Cookie: " + (cookie == null ? "<none>" : cookie));
        });
        route("/secure", this::secure);
        route("/gzip", this::gzip);
        route("/stream", this::stream);
        route("/upload", this::upload);
        route("/status", ex -> {
            String path = ex.getRequestURI().getPath();
            int code = Integer.parseInt(path.substring(path.lastIndexOf('/') + 1));
            text(ex, code, "you asked for " + code);
        });

        server.start();
    }

    public URI baseUri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    // ---------------------------------------------------------------- handlers

    private void echo(HttpExchange ex) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String ct = ex.getRequestHeaders().getFirst("Content-Type");
        text(ex, 200, "method=" + ex.getRequestMethod() + " content-type=" + ct + " body=" + body);
    }

    private void slow(HttpExchange ex) throws IOException {
        long ms = Long.parseLong(query(ex).getOrDefault("ms", "1000"));
        sleepQuietly(ms);
        text(ex, 200, "slept " + ms + "ms");
    }

    private static void sleepQuietly(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Fails with 503 for the first {@code fails} calls of a given {@code key}, then succeeds. */
    private void flaky(HttpExchange ex) throws IOException {
        Map<String, String> q = query(ex);
        int fails = Integer.parseInt(q.getOrDefault("fails", "2"));
        int attempt = flakyAttempts.computeIfAbsent(q.getOrDefault("key", "default"), k -> new AtomicInteger())
                .incrementAndGet();
        if (attempt <= fails) {
            text(ex, 503, "attempt " + attempt + " failed");
        } else {
            text(ex, 200, "succeeded on attempt " + attempt);
        }
    }

    private void secure(HttpExchange ex) throws IOException {
        String expected = "Basic " + Base64.getEncoder()
                .encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        String auth = ex.getRequestHeaders().getFirst("Authorization");
        if (expected.equals(auth)) {
            text(ex, 200, "welcome, " + USER);
        } else {
            ex.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"poc\"");
            text(ex, 401, "unauthorized");
        }
    }

    private void gzip(HttpExchange ex) throws IOException {
        byte[] plain = "The quick brown fox jumps over the lazy dog. ".repeat(200).getBytes(StandardCharsets.UTF_8);
        String accept = ex.getRequestHeaders().getFirst("Accept-Encoding");
        ex.getResponseHeaders().add("X-Original-Length", String.valueOf(plain.length));
        if (accept != null && accept.contains("gzip")) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
                gz.write(plain);
            }
            byte[] compressed = bos.toByteArray();
            ex.getResponseHeaders().add("Content-Encoding", "gzip");
            ex.getResponseHeaders().add("X-Wire-Length", String.valueOf(compressed.length));
            send(ex, 200, "text/plain", compressed);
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

    // ---------------------------------------------------------------- helpers

    private void route(String path, HttpHandler handler) {
        server.createContext(path, ex -> {
            try (ex) {
                handler.handle(ex);
            } catch (Exception e) {
                // Client may have hung up (e.g. timeout demo); nothing useful to do.
            }
        });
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
