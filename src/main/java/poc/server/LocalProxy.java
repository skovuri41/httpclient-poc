package poc.server;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * A deliberately tiny forward proxy for the proxy demos:
 * <ul>
 *   <li>HTTP proxy: absolute-form requests ({@code GET http://host/path}) and {@code CONNECT} tunnels (HTTPS)</li>
 *   <li>SOCKS5 proxy: no-auth CONNECT</li>
 * </ul>
 * It logs one line per client connection it forwards, so demos can prove traffic went through it.
 */
public final class LocalProxy implements AutoCloseable {

    private final ServerSocket http;
    private final ServerSocket socks;
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
    private final List<String> log = new CopyOnWriteArrayList<>();

    public LocalProxy() throws IOException {
        http = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        socks = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        pool.submit(() -> acceptLoop(http, this::handleHttp));
        pool.submit(() -> acceptLoop(socks, this::handleSocks));
    }

    public InetSocketAddress httpAddress() {
        return (InetSocketAddress) http.getLocalSocketAddress();
    }

    public InetSocketAddress socksAddress() {
        return (InetSocketAddress) socks.getLocalSocketAddress();
    }

    /** Returns and clears what the proxy forwarded since the last call. */
    public List<String> drain() {
        List<String> out = new ArrayList<>(log);
        log.clear();
        return out;
    }

    @Override
    public void close() throws IOException {
        http.close();
        socks.close();
        pool.shutdownNow();
    }

    private interface Handler {
        void handle(Socket client) throws IOException;
    }

    private void acceptLoop(ServerSocket server, Handler handler) {
        while (!server.isClosed()) {
            try {
                Socket client = server.accept();
                pool.submit(() -> {
                    try (client) {
                        handler.handle(client);
                    } catch (IOException ignored) {
                        // client or target went away
                    }
                });
            } catch (IOException e) {
                return; // closed
            }
        }
    }

    // ------------------------------------------------------------------ HTTP proxy

    private void handleHttp(Socket client) throws IOException {
        InputStream in = client.getInputStream();
        byte[] head = readHead(in);
        String requestLine = new String(head, StandardCharsets.ISO_8859_1).lines().findFirst().orElse("");
        String[] parts = requestLine.split(" ");
        if (parts.length < 3) return;

        if (parts[0].equalsIgnoreCase("CONNECT")) {
            String[] hp = parts[1].split(":");
            try (Socket target = new Socket(hp[0], Integer.parseInt(hp[1]))) {
                log.add("HTTP proxy  CONNECT " + parts[1] + " (TLS tunnel)");
                client.getOutputStream().write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                pipe(client, target);
            }
        } else {
            URI uri = URI.create(parts[1]); // absolute-form, e.g. http://127.0.0.1:1234/hello
            try (Socket target = new Socket(uri.getHost(), uri.getPort() == -1 ? 80 : uri.getPort())) {
                log.add("HTTP proxy  " + parts[0] + " " + parts[1]);
                target.getOutputStream().write(head); // origin servers must accept absolute-form too
                pipe(client, target);
            }
        }
    }

    private static byte[] readHead(InputStream in) throws IOException {
        ByteArrayOutputStream head = new ByteArrayOutputStream();
        int matched = 0;
        int b;
        while ((b = in.read()) != -1) {
            head.write(b);
            matched = (b == "\r\n\r\n".charAt(matched)) ? matched + 1 : (b == '\r' ? 1 : 0);
            if (matched == 4) break;
        }
        return head.toByteArray();
    }

    // ------------------------------------------------------------------ SOCKS5 proxy

    private void handleSocks(Socket client) throws IOException {
        DataInputStream in = new DataInputStream(client.getInputStream());
        OutputStream out = client.getOutputStream();
        if (in.readUnsignedByte() != 5) return;
        in.readFully(new byte[in.readUnsignedByte()]);  // offered auth methods
        out.write(new byte[]{5, 0});                    // choose "no authentication"

        in.readUnsignedByte();                          // version
        int cmd = in.readUnsignedByte();
        in.readUnsignedByte();                          // reserved
        String host = switch (in.readUnsignedByte()) {
            case 1 -> { byte[] a = new byte[4]; in.readFully(a); yield InetAddress.getByAddress(a).getHostAddress(); }
            case 3 -> { byte[] d = new byte[in.readUnsignedByte()]; in.readFully(d); yield new String(d, StandardCharsets.US_ASCII); }
            case 4 -> { byte[] a = new byte[16]; in.readFully(a); yield InetAddress.getByAddress(a).getHostAddress(); }
            default -> throw new IOException("bad SOCKS address type");
        };
        int port = in.readUnsignedShort();
        if (cmd != 1) {
            out.write(new byte[]{5, 7, 0, 1, 0, 0, 0, 0, 0, 0}); // command not supported
            return;
        }
        try (Socket target = new Socket(host, port)) {
            log.add("SOCKS5      CONNECT " + host + ":" + port);
            out.write(new byte[]{5, 0, 0, 1, 0, 0, 0, 0, 0, 0});
            pipe(client, target);
        }
    }

    // ------------------------------------------------------------------ plumbing

    private void pipe(Socket a, Socket b) throws IOException {
        var upstream = pool.submit(() -> {
            try {
                a.getInputStream().transferTo(b.getOutputStream());
            } catch (IOException ignored) {
            } finally {
                try { b.shutdownOutput(); } catch (IOException ignored) { }
            }
        });
        try {
            b.getInputStream().transferTo(a.getOutputStream());
        } catch (IOException ignored) {
        }
        upstream.cancel(true);
    }
}
