package poc;

import poc.apache.ApacheDemos;
import poc.jdk.JdkDemos;
import poc.server.LocalTestServer;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs each scenario against an embedded local server, first with the JDK client, then with Apache.
 *
 * <pre>
 *   java -jar target/http-clients-poc.jar            # all scenarios + benchmark
 *   java -jar target/http-clients-poc.jar list       # list scenario ids
 *   java -jar target/http-clients-poc.jar retries cookies bench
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
        SCENARIOS.put("async", new Scenario("3. Async / concurrent requests", ClientDemos::asyncConcurrent));
        SCENARIOS.put("timeouts", new Scenario("4. Timeouts", ClientDemos::timeouts));
        SCENARIOS.put("redirects", new Scenario("5. Redirect handling", ClientDemos::redirects));
        SCENARIOS.put("retries", new Scenario("6. Automatic retries (503)", ClientDemos::retries));
        SCENARIOS.put("cookies", new Scenario("7. Cookie management", ClientDemos::cookies));
        SCENARIOS.put("auth", new Scenario("8. Basic authentication", ClientDemos::basicAuth));
        SCENARIOS.put("interceptors", new Scenario("9. Interceptors / middleware", ClientDemos::interceptors));
        SCENARIOS.put("streaming", new Scenario("10. Streaming a chunked response", ClientDemos::streaming));
        SCENARIOS.put("compression", new Scenario("11. Gzip compression", ClientDemos::compression));
        SCENARIOS.put("multipart", new Scenario("12. Multipart file upload", ClientDemos::multipart));
        SCENARIOS.put("pooling", new Scenario("13. Connection pooling & limits", ClientDemos::connectionPooling));
        SCENARIOS.put("errors", new Scenario("14. Error handling", ClientDemos::errorHandling));
    }

    public static void main(String[] args) throws Exception {
        List<String> requested = Arrays.asList(args);
        if (requested.contains("list")) {
            SCENARIOS.forEach((id, s) -> System.out.printf("  %-13s %s%n", id, s.title()));
            System.out.printf("  %-13s %s%n", "bench", "15. Micro-benchmark (localhost, indicative only)");
            return;
        }
        boolean all = requested.isEmpty() || requested.contains("all");

        try (LocalTestServer server = new LocalTestServer()) {
            System.out.println("Local test server on " + server.baseUri());
            List<ClientDemos> clients = List.of(new JdkDemos(server.baseUri()), new ApacheDemos(server.baseUri()));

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
        Out.section("bench", "15. Micro-benchmark: " + n + " GETs to localhost (indicative only)");
        System.out.printf("  %-22s %14s %16s %14s%n", "client", "sequential ms", "concurrent ms", "connections");
        for (ClientDemos client : clients) {
            long[] r = client.benchmark(n);
            System.out.printf("  %-22s %14d %16d %14d%n", client.name(), r[0], r[1], r[2]);
        }
        System.out.println("  (concurrent: JDK sendAsync vs Apache async client with maxConnPerRoute=50)");
    }
}
