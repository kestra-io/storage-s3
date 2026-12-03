package io.kestra.storage.s3;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.serializers.JacksonMapper;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

class S3ProxySettingsTest {
    private static ProxyConfiguration yaml(String yaml) throws IOException {
        return JacksonMapper.ofYaml().readValue(yaml, ProxyConfiguration.class);
    }

    @Test
    void nullMeansNoProxy() {
        assertThat(S3ProxySettings.resolve(null).isPresent(), is(false));
    }

    @Test
    void resolvesANumericPort() throws IOException {
        var settings = S3ProxySettings.resolve(yaml("""
            type: HTTP
            address: proxy.example.com
            port: 3128
            username: kestra
            password: s3cr3t
            """)).orElseThrow();

        assertThat(settings.host(), is("proxy.example.com"));
        assertThat(settings.port(), is(3128));
        assertThat(settings.scheme(), is("http"));
        assertThat(settings.username(), is("kestra"));
        assertThat(settings.password(), is("s3cr3t"));
    }

    @Test
    void resolvesAStringPortWithoutCredentials() throws IOException {
        var settings = S3ProxySettings.resolve(yaml("""
            type: HTTP
            address: proxy.example.com
            port: "8080"
            """)).orElseThrow();

        assertThat(settings.port(), is(8080));
        assertThat(settings.hasCredentials(), is(false));
    }

    @Test
    void namesTheInvalidField() throws IOException {
        var proxy = yaml("""
            type: HTTP
            address: proxy.example.com
            port: abc
            username: user
            password: s3cret-pw
            """);

        var e = assertThrows(IllegalArgumentException.class, () -> S3ProxySettings.resolve(proxy));
        assertThat(e.getMessage(), containsString("invalid port, expected an integer"));
        assertThat(e.getMessage(), not(containsString("s3cret-pw")));
    }

    @Test
    void typeDefaultsToNoProxy() throws IOException {
        assertThat(S3ProxySettings.resolve(yaml("""
            address: proxy.example.com
            port: 3128
            """)).isPresent(), is(false));
    }

    @Test
    void nullTypeMeansNoProxy() {
        var proxy = ProxyConfiguration.builder()
            .type(null)
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128))
            .build();

        assertThat(S3ProxySettings.resolve(proxy).isPresent(), is(false));
    }

    @Test
    void directOrBlankAddressMeansNoProxy() throws IOException {
        assertThat(S3ProxySettings.resolve(yaml("""
            type: DIRECT
            address: proxy.example.com
            port: 3128
            """)).isPresent(), is(false));
        assertThat(S3ProxySettings.resolve(yaml("""
            type: HTTP
            address: ""
            """)).isPresent(), is(false));
    }

    @Test
    void rejectsSocks() throws IOException {
        var e = assertThrows(IllegalArgumentException.class, () -> S3ProxySettings.resolve(yaml("""
            type: SOCKS
            address: proxy.example.com
            port: 1080
            """)));
        assertThat(e.getMessage(), containsString("only HTTP proxies are supported, got SOCKS"));
    }

    @Test
    void rejectsAMissingPort() throws IOException {
        var e = assertThrows(IllegalArgumentException.class, () -> S3ProxySettings.resolve(yaml("""
            type: HTTP
            address: proxy.example.com
            """)));
        assertThat(e.getMessage(), containsString("port is required"));
    }

    @Test
    void rejectsHalfCredentials() throws IOException {
        var e = assertThrows(IllegalArgumentException.class, () -> S3ProxySettings.resolve(yaml("""
            type: HTTP
            address: proxy.example.com
            port: 3128
            username: kestra
            """)));
        assertThat(e.getMessage(), containsString("username and password must be set together"));
    }

    @Test
    void toStringMasksThePassword() {
        var settings = new S3ProxySettings("proxy.example.com", 3128, "http", "kestra", "s3cr3t");

        assertThat(settings.toString(), not(containsString("s3cr3t")));
        assertThat(settings.toString(), containsString("proxy.example.com"));
    }
}
