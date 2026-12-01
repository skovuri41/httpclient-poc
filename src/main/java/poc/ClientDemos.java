package poc;

/**
 * The same set of scenarios, implemented once per client library.
 * Compare {@link poc.jdk.JdkDemos} and {@link poc.apache.ApacheDemos} method by method.
 */
public interface ClientDemos {
    String name();

    void simpleGet() throws Exception;

    void postJson() throws Exception;

    void asyncConcurrent() throws Exception;

    void timeouts() throws Exception;

    void redirects() throws Exception;

    void retries() throws Exception;

    void cookies() throws Exception;

    void basicAuth() throws Exception;

    void interceptors() throws Exception;

    void streaming() throws Exception;

    void compression() throws Exception;

    void multipart() throws Exception;

    void connectionPooling() throws Exception;

    void errorHandling() throws Exception;

    /** Returns {sequentialMillis, concurrentMillis, distinctConnectionsUsedConcurrently}. */
    long[] benchmark(int requests) throws Exception;
}
