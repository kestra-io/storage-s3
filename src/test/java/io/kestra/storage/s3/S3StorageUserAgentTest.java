package io.kestra.storage.s3;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;

import io.kestra.core.tenant.TenantService;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;

/**
 * Records the {@code User-Agent} of every request the storage sends, through a recording relay placed in front of LocalStack.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class S3StorageUserAgentTest {
    private static final String BUCKET = "kestra-user-agent-test";
    private static final String MAIN = TenantService.MAIN_TENANT;

    private LocalStackContainer localstack;
    private RecordingRelay relay;
    private S3Storage storage;

    @BeforeAll
    void start() throws IOException {
        localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8.1")).withServices(S3);
        localstack.start();
        relay = new RecordingRelay(localstack.getHost(), localstack.getMappedPort(4566));

        storage = S3Storage.builder()
            .accessKey(localstack.getAccessKey())
            .secretKey(localstack.getSecretKey())
            .bucket(BUCKET)
            .region(localstack.getRegion())
            .forcePathStyle(true)
            .endpoint("http://127.0.0.1:" + relay.port())
            .build();
        storage.init();
        storage.createBucket();
    }

    @AfterAll
    void stop() throws IOException {
        if (storage != null) {
            storage.close();
        }
        if (relay != null) {
            relay.close();
        }
        if (localstack != null) {
            localstack.stop();
        }
    }

    @Test
    void crtUploadAndDownloadSendThePluginUserAgent() throws IOException {
        var uri = URI.create("/user-agent/file.txt");
        storage.put(MAIN, null, uri, new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        assertThat(new String(storage.get(MAIN, null, uri).readAllBytes(), StandardCharsets.UTF_8), is("hello"));

        var objectRequests = relay.requests().stream().filter(r -> r.target().contains("/user-agent/file.txt")).toList();
        assertThat(userAgentsOf(objectRequests, "PUT"), not(empty()));
        assertThat(userAgentsOf(objectRequests, "GET"), not(empty()));
        // uploads and downloads go through the CRT client, the transfer manager may add multipart POSTs
        assertThat(objectRequests.stream().map(RecordingRelay.Request::userAgent).toList(), everyItem(allOf(containsString("md/http#s3crt"), containsString("kestra-storage-s3/"))));
    }

    @Test
    void syncClientSendsThePluginUserAgent() throws IOException {
        var uri = URI.create("/user-agent/sync.txt");
        storage.put(MAIN, null, uri, new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        assertThat(storage.exists(MAIN, null, uri), is(true));

        var heads = userAgentsOf(relay.requests().stream().filter(r -> r.target().endsWith("/user-agent/sync.txt")).toList(), "HEAD");
        assertThat(heads, not(empty()));
        assertThat(heads, everyItem(containsString("kestra-storage-s3/")));
    }

    private static List<String> userAgentsOf(List<RecordingRelay.Request> requests, String method) {
        return requests.stream().filter(r -> r.method().equals(method)).map(RecordingRelay.Request::userAgent).toList();
    }

    /**
     * Plain HTTP relay that records each request head, then forwards it to {@code upstream}, one request per connection.
     */
    static final class RecordingRelay implements Closeable {
        record Request(String method, String target, String userAgent) {}

        private final ServerSocket server;
        private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
            var thread = new Thread(r, "recording-relay");
            thread.setDaemon(true);
            return thread;
        });
        private final String upstreamHost;
        private final int upstreamPort;
        private final List<Request> requests = new CopyOnWriteArrayList<>();

        RecordingRelay(String upstreamHost, int upstreamPort) throws IOException {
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
            try (client; var upstream = new Socket(upstreamHost, upstreamPort)) {
                var in = client.getInputStream();
                var head = readHead(in);
                if (head == null) {
                    return;
                }
                var lines = head.split("\r\n");
                var requestLine = lines[0].split(" ");
                var forwarded = new StringBuilder(lines[0]).append("\r\n");
                String userAgent = null;
                for (var i = 1; i < lines.length; i++) {
                    var lower = lines[i].toLowerCase();
                    if (lower.startsWith("user-agent:")) {
                        userAgent = lines[i].substring(lines[i].indexOf(':') + 1).trim();
                    }
                    if (!lower.startsWith("connection:")) {
                        forwarded.append(lines[i]).append("\r\n");
                    }
                }
                requests.add(new Request(requestLine[0], requestLine[1], userAgent));
                forwarded.append("Connection: close\r\n\r\n");

                var upstreamOut = upstream.getOutputStream();
                upstreamOut.write(forwarded.toString().getBytes(StandardCharsets.ISO_8859_1));
                upstreamOut.flush();
                var upload = executor.submit(() -> {
                    try {
                        in.transferTo(upstreamOut);
                    } catch (IOException ignored) {
                        // the other side closed
                    }
                });
                upstream.getInputStream().transferTo(client.getOutputStream());
                upload.cancel(true);
            } catch (IOException ignored) {
                // the client may hang up at any time
            }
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

        @Override
        public void close() throws IOException {
            server.close();
            executor.shutdownNow();
        }
    }
}
