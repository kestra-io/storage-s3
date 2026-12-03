package io.kestra.storage.s3;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.tenant.TenantService;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.STS;

/**
 * The fake S3 and STS hosts do not resolve: a call that does not go through the proxy cannot reach LocalStack.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class S3StorageProxyTest {
    private static final String BUCKET = "kestra-proxy-test";
    private static final String USER = "kestra";
    private static final String PASSWORD = "s3cr3t";
    private static final String S3_HOST = "s3.proxy-test.invalid";
    private static final String STS_HOST = "sts.proxy-test.invalid";
    private static final String MAIN = TenantService.MAIN_TENANT;

    private LocalStackContainer localstack;

    @BeforeAll
    void startLocalstack() throws IOException {
        localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8.1")).withServices(S3, STS);
        localstack.start();
        System.setProperty("aws.accessKeyId", localstack.getAccessKey());
        System.setProperty("aws.secretAccessKey", localstack.getSecretKey());

        var direct = storage(null).endpoint(localstack.getEndpoint().toString()).build();
        direct.init();
        try {
            direct.createBucket();
        } finally {
            direct.close();
        }
    }

    @AfterAll
    void stopLocalstack() {
        System.clearProperty("aws.accessKeyId");
        System.clearProperty("aws.secretAccessKey");
        if (localstack != null) {
            localstack.stop();
        }
    }

    private S3Storage.S3StorageBuilder storage(ProxyConfiguration proxy) {
        return S3Storage.builder()
            .accessKey(localstack.getAccessKey())
            .secretKey(localstack.getSecretKey())
            .bucket(BUCKET)
            .region(localstack.getRegion())
            .forcePathStyle(true)
            .proxy(proxy);
    }

    private static ProxyConfiguration proxyConfiguration(int port, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port))
            .username(Property.ofValue(USER))
            .password(Property.ofValue(password))
            .build();
    }

    private TestHttpProxy proxy(boolean tunnelToLocalstack) throws IOException {
        return new TestHttpProxy(USER, PASSWORD, localstack.getHost(), localstack.getMappedPort(4566), tunnelToLocalstack);
    }

    private static boolean via(TestHttpProxy proxy, String method, String hostFragment) {
        return proxy.requests().stream().anyMatch(r -> r.authenticated() && r.method().equals(method) && r.target().contains(hostFragment));
    }

    @Test
    void forwardsApacheAndCrtThroughTheAuthenticatedProxy() throws IOException {
        try (var proxy = proxy(true)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD)).endpoint("http://" + S3_HOST + ":4566").build();
            storage.init();
            try {
                var uri = URI.create("/proxy/file.txt");
                storage.put(MAIN, null, uri, new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));

                assertThat(new String(storage.get(MAIN, null, uri).readAllBytes(), StandardCharsets.UTF_8), is("hello"));
                assertThat(storage.exists(MAIN, null, uri), is(true));
                assertThat(storage.list(MAIN, null, URI.create("/proxy")), hasSize(1));
                assertThat(storage.delete(MAIN, null, uri), is(true));
            } finally {
                storage.close();
            }

            assertThat(proxy.requests(), not(empty()));
            assertThat(proxy.requests().stream().allMatch(TestHttpProxy.Request::authenticated), is(true));
            // the CRT client (uploads, downloads) always tunnels, the Apache client (HEAD, LIST, DELETE) forwards plain HTTP
            assertThat(via(proxy, "CONNECT", S3_HOST + ":4566"), is(true));
            assertThat(via(proxy, "HEAD", S3_HOST), is(true));
            assertThat(via(proxy, "DELETE", S3_HOST), is(true));
        }
    }

    @Test
    void wrongPasswordFailsInsteadOfGoingDirect() throws IOException {
        try (var proxy = proxy(true)) {
            var storage = storage(proxyConfiguration(proxy.port(), "wrong")).endpoint("http://" + S3_HOST + ":4566").build();
            storage.init();
            try {
                assertThrows(Exception.class, () -> storage.exists(MAIN, null, URI.create("/proxy/file.txt")));
                assertThrows(
                    Exception.class,
                    () -> storage.put(MAIN, null, URI.create("/proxy/file.txt"), new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)))
                );
            } finally {
                storage.close();
            }

            assertThat(proxy.requests(), not(empty()));
            assertThat(proxy.requests().stream().noneMatch(TestHttpProxy.Request::authenticated), is(true));
        }
    }

    @Test
    void sendsAnAuthenticatedConnectFromTheApacheClient() throws IOException {
        try (var proxy = proxy(false)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD)).endpoint("https://" + S3_HOST).build();
            storage.init();
            try {
                assertThrows(Exception.class, () -> storage.exists(MAIN, null, URI.create("/proxy/file.txt")));
            } finally {
                storage.close();
            }

            assertThat(via(proxy, "CONNECT", S3_HOST + ":443"), is(true));
        }
    }

    @Test
    void sendsAnAuthenticatedConnectFromTheCrtClient() throws IOException {
        try (var proxy = proxy(false)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD)).endpoint("https://" + S3_HOST).build();
            storage.init();
            try {
                assertThrows(
                    Exception.class,
                    () -> storage.put(MAIN, null, URI.create("/proxy/file.txt"), new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)))
                );
            } finally {
                storage.close();
            }

            assertThat(via(proxy, "CONNECT", S3_HOST + ":443"), is(true));
        }
    }

    @Test
    void sendsAnAuthenticatedConnectFromTheStsClient() throws IOException {
        try (var proxy = proxy(false)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD))
                .endpoint("http://" + S3_HOST + ":4566")
                .stsRoleArn("arn:aws:iam::000000000000:role/test")
                .stsEndpointOverride("https://" + STS_HOST)
                .build();
            storage.init();
            try {
                assertThrows(Exception.class, () -> storage.exists(MAIN, null, URI.create("/proxy/file.txt")));
            } finally {
                storage.close();
            }

            assertThat(via(proxy, "CONNECT", STS_HOST + ":443"), is(true));
        }
    }

    @Test
    void assumesTheRoleThroughTheProxy() throws IOException {
        try (var proxy = proxy(true)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD))
                .endpoint("http://" + S3_HOST + ":4566")
                .stsRoleArn("arn:aws:iam::000000000000:role/test")
                .stsEndpointOverride("http://" + STS_HOST + ":4566")
                .build();
            storage.init();
            try {
                assertThat(storage.exists(MAIN, null, URI.create("/proxy/missing.txt")), is(false));
            } finally {
                storage.close();
            }

            assertThat(via(proxy, "POST", STS_HOST), is(true));
            assertThat(via(proxy, "HEAD", S3_HOST), is(true));
        }
    }

    @Test
    void exchangesTheWebIdentityTokenThroughTheProxy(@TempDir Path tmp) throws IOException {
        var tokenFile = Files.writeString(tmp.resolve("token"), "web-identity-token");
        // the static system-property credentials would win the chain before web identity
        var accessKey = System.clearProperty("aws.accessKeyId");
        var secretKey = System.clearProperty("aws.secretAccessKey");
        System.setProperty("aws.webIdentityTokenFile", tokenFile.toString());
        System.setProperty("aws.roleArn", "arn:aws:iam::000000000000:role/test");
        try (var proxy = proxy(true)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD))
                .accessKey(null)
                .secretKey(null)
                .endpoint("http://" + S3_HOST + ":4566")
                .stsEndpointOverride("http://" + STS_HOST + ":4566")
                .build();
            storage.init();
            try {
                // the outcome of the S3 call does not matter, only that the token exchange went through the proxy
                try {
                    storage.exists(MAIN, null, URI.create("/proxy/missing.txt"));
                } catch (Exception ignored) {
                    // LocalStack may refuse the fake token
                }
            } finally {
                storage.close();
            }

            assertThat(via(proxy, "POST", STS_HOST), is(true));
            assertThat(proxy.requests().stream().allMatch(TestHttpProxy.Request::authenticated), is(true));
        } finally {
            System.clearProperty("aws.webIdentityTokenFile");
            System.clearProperty("aws.roleArn");
            System.setProperty("aws.accessKeyId", accessKey);
            System.setProperty("aws.secretAccessKey", secretKey);
        }
    }

    @Test
    void feedsTheAssumeRoleFromAProxiedWebIdentityExchange(@TempDir Path tmp) throws IOException {
        var tokenFile = Files.writeString(tmp.resolve("token"), "web-identity-token");
        var accessKey = System.clearProperty("aws.accessKeyId");
        var secretKey = System.clearProperty("aws.secretAccessKey");
        System.setProperty("aws.webIdentityTokenFile", tokenFile.toString());
        System.setProperty("aws.roleArn", "arn:aws:iam::000000000000:role/web-identity");
        try (var proxy = proxy(true)) {
            var storage = storage(proxyConfiguration(proxy.port(), PASSWORD))
                .accessKey(null)
                .secretKey(null)
                .endpoint("http://" + S3_HOST + ":4566")
                .stsRoleArn("arn:aws:iam::000000000000:role/test")
                .stsEndpointOverride("http://" + STS_HOST + ":4566")
                .build();
            storage.init();
            try {
                try {
                    storage.exists(MAIN, null, URI.create("/proxy/missing.txt"));
                } catch (Exception ignored) {
                    // LocalStack may refuse the fake token
                }
            } finally {
                storage.close();
            }

            // one POST for the web identity exchange, one for the AssumeRole it feeds: both must go through the proxy
            var stsPosts = proxy.requests().stream().filter(r -> r.method().equals("POST") && r.target().contains(STS_HOST)).count();
            assertThat(stsPosts >= 2, is(true));
            assertThat(proxy.requests().stream().allMatch(TestHttpProxy.Request::authenticated), is(true));
        } finally {
            System.clearProperty("aws.webIdentityTokenFile");
            System.clearProperty("aws.roleArn");
            System.setProperty("aws.accessKeyId", accessKey);
            System.setProperty("aws.secretAccessKey", secretKey);
        }
    }

    @Test
    void rejectsSocks() {
        var socks = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(1080))
            .build();
        var storage = storage(socks).endpoint("http://" + S3_HOST + ":4566").build();

        var e = assertThrows(IllegalArgumentException.class, storage::init);
        assertThat(e.getMessage(), containsString("only HTTP proxies are supported"));
    }
}
