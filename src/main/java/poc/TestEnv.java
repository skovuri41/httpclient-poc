package poc;

import poc.server.LocalProxy;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Arrays;

/**
 * Everything the demos need to reach the embedded servers.
 *
 * @param http       plain HTTP/1.1 server (most scenarios)
 * @param https      HTTPS/1.1 server, cert for 127.0.0.1 signed by the test CA, client cert optional (mTLS)
 * @param wrongHost  HTTPS server whose cert is for "wrong.example" (hostname verification demo)
 * @param h2         HTTPS server speaking HTTP/2 and HTTP/1.1 via ALPN
 * @param proxy      local HTTP (CONNECT-capable) and SOCKS5 proxy that records what it forwarded
 */
public record TestEnv(URI http, URI https, URI wrongHost, URI h2, LocalProxy proxy) {

    public static final char[] TLS_PASSWORD = "changeit".toCharArray();

    public InetSocketAddress httpProxy() {
        return proxy.httpAddress();
    }

    public InetSocketAddress socksProxy() {
        return proxy.socksAddress();
    }

    /** Opens a test keystore from src/main/resources/tls. */
    public static InputStream tls(String file) {
        InputStream in = TestEnv.class.getResourceAsStream("/tls/" + file);
        if (in == null) throw new IllegalStateException("missing /tls/" + file + " (run scripts/gen-test-certs.sh)");
        return in;
    }

    public static java.net.URL tlsUrl(String file) {
        return TestEnv.class.getResource("/tls/" + file);
    }

    /** A lazily generated stream of {@code size} bytes: lets us upload large bodies without holding them in memory. */
    public static InputStream generated(long size) {
        return new InputStream() {
            long left = size;

            @Override
            public int read() {
                if (left <= 0) return -1;
                left--;
                return 'x';
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (left <= 0) return -1;
                int n = (int) Math.min(len, left);
                Arrays.fill(b, off, off + n, (byte) 'x');
                left -= n;
                return n;
            }
        };
    }
}
