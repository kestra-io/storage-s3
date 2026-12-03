package io.kestra.storage.s3;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * In-process HTTP proxy answering 407 until it receives the right Basic {@code Proxy-Authorization}. Authenticated
 * absolute-form requests are forwarded to {@code upstream}. Authenticated {@code CONNECT}s are recorded then either
 * tunnelled to {@code upstream} (plain HTTP inside, the CRT client always tunnels) or answered with a 502 (no TLS to
 * terminate).
 */
final class TestHttpProxy implements Closeable {
    record Request(String method, String target, boolean authenticated) {}

    private final ServerSocket server;
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        var thread = new Thread(r, "test-http-proxy");
        thread.setDaemon(true);
        return thread;
    });
    private final String expectedAuthorization;
    private final String upstreamHost;
    private final int upstreamPort;
    private final boolean tunnelToUpstream;
    private final List<Request> requests = new CopyOnWriteArrayList<>();

    TestHttpProxy(String username, String password, String upstreamHost, int upstreamPort, boolean tunnelToUpstream) throws IOException {
        this.tunnelToUpstream = tunnelToUpstream;
        this.expectedAuthorization = "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        this.upstreamHost = upstreamHost;
        this.upstreamPort = upstreamPort;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        executor.submit(this::acceptLoop);
    }

    int port() {
        return server.getLocalPort();
    }

    List<Request> requests() {
        return List.copyOf(requests);
    }

    private void acceptLoop() {
        while (!server.isClosed()) {
            try {
                var socket = server.accept();
                executor.submit(() -> handle(socket));
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(Socket client) {
        try (client) {
            var in = client.getInputStream();
            var out = client.getOutputStream();
            var head = readHead(in);
            if (head == null) {
                return;
            }
            var lines = new ArrayList<>(List.of(head.split("\r\n")));
            var requestLine = lines.removeFirst().split(" ");
            var method = requestLine[0];
            var target = requestLine[1];
            String authorization = null;
            for (var line : lines) {
                var lower = line.toLowerCase();
                if (lower.startsWith("proxy-authorization:")) {
                    authorization = line.substring(line.indexOf(':') + 1).trim();
                }
            }

            var authenticated = expectedAuthorization.equals(authorization);
            requests.add(new Request(method, target, authenticated));

            if (!authenticated) {
                write(out, "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            } else if ("CONNECT".equals(method) && tunnelToUpstream) {
                write(out, "HTTP/1.1 200 Connection Established\r\n\r\n");
                pipe(client, in, out, new byte[0]);
            } else if ("CONNECT".equals(method)) {
                write(out, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            } else {
                forward(client, in, out, requestLine, lines);
            }
        } catch (IOException ignored) {
            // the client may hang up at any time
        }
    }

    private void forward(Socket client, InputStream in, OutputStream out, String[] requestLine, List<String> headers) throws IOException {
        var uri = URI.create(requestLine[1]);
        var path = (uri.getRawPath().isEmpty() ? "/" : uri.getRawPath()) + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());

        // one request per connection, so that every request is parsed and recorded
        var forwarded = new StringBuilder(requestLine[0]).append(' ').append(path).append(' ').append(requestLine[2]).append("\r\n");
        for (var header : headers) {
            var lower = header.toLowerCase();
            if (!lower.startsWith("proxy-") && !lower.startsWith("connection:") && !header.isEmpty()) {
                forwarded.append(header).append("\r\n");
            }
        }
        forwarded.append("Connection: close\r\n\r\n");

        pipe(client, in, out, forwarded.toString().getBytes(StandardCharsets.ISO_8859_1));
    }

    private void pipe(Socket client, InputStream in, OutputStream out, byte[] prefix) throws IOException {
        try (var upstream = new Socket(upstreamHost, upstreamPort)) {
            var upstreamOut = upstream.getOutputStream();
            upstreamOut.write(prefix);
            upstreamOut.flush();

            var upload = executor.submit(() -> {
                try {
                    in.transferTo(upstreamOut);
                    upstream.shutdownOutput();
                } catch (IOException ignored) {
                    // the other side closed
                }
            });
            upstream.getInputStream().transferTo(out);
            out.flush();
            upload.cancel(true);
        }
        client.shutdownOutput();
    }

    private static String readHead(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            buffer.write(b);
            var size = buffer.size();
            if (size >= 4) {
                var bytes = buffer.toByteArray();
                if (bytes[size - 4] == '\r' && bytes[size - 3] == '\n' && bytes[size - 2] == '\r' && bytes[size - 1] == '\n') {
                    return new String(bytes, 0, size - 4, StandardCharsets.ISO_8859_1);
                }
            }
        }
        return null;
    }

    private static void write(OutputStream out, String response) throws IOException {
        out.write(response.getBytes(StandardCharsets.ISO_8859_1));
        out.flush();
    }

    @Override
    public void close() throws IOException {
        server.close();
        executor.shutdownNow();
    }
}
