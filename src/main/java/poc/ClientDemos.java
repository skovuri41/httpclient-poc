package poc;

/**
 * The same set of scenarios, implemented once per client library.
 * Compare {@link poc.jdk.JdkDemos} and {@link poc.apache.ApacheDemos} method by method.
 * Where a library has no built-in support, its method shows the workaround (or that the feature is absent).
 */
public interface ClientDemos {
    String name();

    void simpleGet() throws Exception;

    void postJson() throws Exception;

    /** HTTP/1.1 vs HTTP/2: ALPN negotiation and multiplexing many requests over one connection. */
    void http2() throws Exception;

    void asyncConcurrent() throws Exception;

    /** Reactive Streams request and response bodies. */
    void reactive() throws Exception;

    /** Connection reuse, per-host limits, idle/stale connection eviction. */
    void connectionPooling() throws Exception;

    /** Minimal-boilerplate facade. */
    void fluent() throws Exception;

    /** Response streaming and request-body streaming without buffering. */
    void streaming() throws Exception;

    /** gzip and deflate. */
    void compression() throws Exception;

    void multipart() throws Exception;

    /** Global inspection/modification of headers and payloads. */
    void interceptors() throws Exception;

    /** Custom truststore, client certificates (mTLS), protocols/ciphers, hostname verification. */
    void tls() throws Exception;

    /** Basic, Digest, Bearer (NTLM/Kerberos explained). */
    void authentication() throws Exception;

    /** RFC 6265 cookies: Path scoping, Max-Age expiry. */
    void cookies() throws Exception;

    /** 301/302/307/308, method rewriting, loops, custom rules. */
    void redirects() throws Exception;

    /** HTTP proxy, HTTPS via CONNECT, SOCKS, per-request routing rules. */
    void proxy() throws Exception;

    void timeouts() throws Exception;

    /** Retries after 503 and after an I/O failure. */
    void retries() throws Exception;

    /** Client-side HTTP caching (Cache-Control, ETag). */
    void caching() throws Exception;

    void errorHandling() throws Exception;

    /** Returns {sequentialMillis, concurrentMillis, distinctConnectionsUsedConcurrently}. */
    long[] benchmark(int requests) throws Exception;
}
