package poc;

import poc.apache.ApacheDemos;
import poc.jdk.JdkDemos;
import poc.server.H2TestServer;
import poc.server.LocalProxy;
import poc.server.LocalTestServer;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs each scenario against embedded local servers, first with the JDK client, then with Apache.
 *
 * <pre>
 *   java -jar target/http-clients-poc.jar            # all scenarios + benchmark
 *   java -jar target/http-clients-poc.jar list       # list scenario ids
 *   java -jar target/http-clients-poc.jar tls proxy bench
 * </pre>
 */
public final class App {

    @FunctionalInterface
    interface Demo {
        void run(ClientDemos client) throws Exception;
    }

    record Scenario(String title, Demo demo) {}

    private static final Map<String, Scenario> SCENARIOS = new LinkedHashMap<>();

    static {
        SCENARIOS.put("get", new Scenario("1. Simple synchronous GET", ClientDemos::simpleGet));
        SCENARIOS.put("post", new Scenario("2. POST JSON with headers", ClientDemos::postJson));
        SCENARIOS.put("http2", new Scenario("3. HTTP/1.1 vs HTTP/2: ALPN negotiation & multiplexing", ClientDemos::http2));
        SCENARIOS.put("async", new Scenario("4. Non-blocking async requests", ClientDemos::asyncConcurrent));
        SCENARIOS.put("reactive", new Scenario("5. Reactive Streams bodies", ClientDemos::reactive));
        SCENARIOS.put("pooling", new Scenario("6. Connection pooling, limits & eviction", ClientDemos::connectionPooling));
        SCENARIOS.put("fluent", new Scenario("7. Fluent API", ClientDemos::fluent));
        SCENARIOS.put("streaming", new Scenario("8. Streaming responses & uploads", ClientDemos::streaming));
        SCENARIOS.put("compression", new Scenario("9. Compression: gzip & deflate", ClientDemos::compression));
        SCENARIOS.put("multipart", new Scenario("10. Multipart file upload", ClientDemos::multipart));
        SCENARIOS.put("interceptors", new Scenario("11. Interceptors: headers & payloads", ClientDemos::interceptors));
        SCENARIOS.put("tls", new Scenario("12. Custom TLS: truststore, mTLS, ciphers, hostname verification", ClientDemos::tls));
        SCENARIOS.put("auth", new Scenario("13. Authentication: Basic, Digest, Bearer", ClientDemos::authentication));
        SCENARIOS.put("cookies", new Scenario("14. Cookies: RFC 6265 path & expiry", ClientDemos::cookies));
        SCENARIOS.put("redirects", new Scenario("15. Redirects: 301/302/303/307/308, loops, rules", ClientDemos::redirects));
        SCENARIOS.put("proxy", new Scenario("16. Proxy & routing: HTTP, CONNECT, SOCKS", ClientDemos::proxy));
        SCENARIOS.put("timeouts", new Scenario("17. Timeouts", ClientDemos::timeouts));
        SCENARIOS.put("retries", new Scenario("18. Automatic retries: 503 & I/O failures", ClientDemos::retries));
        SCENARIOS.put("caching", new Scenario("19. Client-side HTTP caching", ClientDemos::caching));
        SCENARIOS.put("errors", new Scenario("20. Error handling", ClientDemos::errorHandling));
    }

    public static void main(String[] args) throws Exception {
        // The JDK client's idle-connection timeout is a JVM-wide property read once; shortened so the pooling
        // demo can show eviction in seconds (default 30 s). Must be set before the first HttpClient is created.
        System.setProperty("jdk.httpclient.keepalive.timeout", "2");
        // The JDK client advertises SETTINGS_MAX_CONCURRENT_STREAMS=0 (no server push) by default. That is legal
        // HTTP/2, but the Apache httpcore5-h2 test server rejects it and resets the connection. Advertising a
        // positive value works around that server bug. (JDK clients talking to Apache h2 servers need this too.)
        System.setProperty("jdk.httpclient.maxstreams", "100");

        List<String> requested = Arrays.asList(args);
        if (requested.contains("list")) {
            SCENARIOS.forEach((id, s) -> System.out.printf("  %-13s %s%n", id, s.title()));
            System.out.printf("  %-13s %s%n", "bench", "21. Micro-benchmark (localhost, indicative only)");
            return;
        }
        boolean all = requested.isEmpty() || requested.contains("all");

        try (LocalTestServer server = new LocalTestServer();
             H2TestServer h2 = new H2TestServer();
             LocalProxy proxy = new LocalProxy()) {
            TestEnv env = new TestEnv(server.baseUri(), server.httpsUri(), server.wrongHostUri(), h2.baseUri(), proxy);
            System.out.printf("Servers: http %s | https %s | https(wrong host) %s | h2 %s | proxy http %s socks %s%n",
                    env.http(), env.https(), env.wrongHost(), env.h2(), env.httpProxy(), env.socksProxy());
            List<ClientDemos> clients = List.of(new JdkDemos(env), new ApacheDemos(env));

            for (Map.Entry<String, Scenario> e : SCENARIOS.entrySet()) {
                if (!all && !requested.contains(e.getKey())) continue;
                Out.section(e.getKey(), e.getValue().title());
                for (ClientDemos client : clients) {
                    Out.client(client.name());
                    try {
                        e.getValue().demo().run(client);
                    } catch (Exception ex) {
                        Out.info("FAILED: %s: %s", ex.getClass().getName(), ex.getMessage());
                    }
                }
            }

            if (all || requested.contains("bench")) {
                runBenchmark(clients);
            }
        }
    }

    private static void runBenchmark(List<ClientDemos> clients) throws Exception {
        int n = 2000;
        Out.section("bench", "21. Micro-benchmark: " + n + " GETs to localhost (indicative only)");
        System.out.printf("  %-22s %14s %16s %14s%n", "client", "sequential ms", "concurrent ms", "connections");
        for (ClientDemos client : clients) {
            long[] r = client.benchmark(n);
            System.out.printf("  %-22s %14d %16d %14d%n", client.name(), r[0], r[1], r[2]);
        }
        System.out.println("  (concurrent: JDK sendAsync vs Apache async client with maxConnPerRoute=50)");
    }
}
