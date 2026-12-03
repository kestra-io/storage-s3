package io.kestra.storage.s3;

import java.net.Proxy;
import java.util.Map;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.property.PropertyContext;

/**
 * Proxy settings resolved from the server configuration, which has no RunContext: the values are read as is.
 */
record S3ProxySettings(String host, int port, String scheme, String username, String password) {

    private static final PropertyContext AS_IS = new PropertyContext() {
        @Override
        public String render(String inline, Map<String, Object> variables) {
            return inline;
        }

        @Override
        public Map<String, Object> render(Map<String, Object> inline, Map<String, Object> variables) {
            return inline;
        }
    };

    static Optional<S3ProxySettings> resolve(ProxyConfiguration proxy) {
        if (proxy == null) {
            return Optional.empty();
        }

        var type = read(proxy.getType(), Proxy.Type.class);
        var address = read(proxy.getAddress(), String.class);
        if (type == Proxy.Type.DIRECT || StringUtils.isBlank(address)) {
            return Optional.empty();
        }
        if (type == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("S3 storage proxy: only HTTP proxies are supported, got SOCKS");
        }

        var port = read(proxy.getPort(), Integer.class);
        if (port == null || port < 1 || port > 65535) {
            throw new IllegalArgumentException("S3 storage proxy: port is required when address is set, and must be between 1 and 65535");
        }

        var username = read(proxy.getUsername(), String.class);
        var password = read(proxy.getPassword(), String.class);
        if (StringUtils.isEmpty(username) != StringUtils.isEmpty(password)) {
            throw new IllegalArgumentException("S3 storage proxy: username and password must be set together");
        }

        return Optional.of(
            new S3ProxySettings(
                address.trim(), port, "http", StringUtils.defaultIfEmpty(username, null), StringUtils.defaultIfEmpty(password, null)
            )
        );
    }

    boolean hasCredentials() {
        return username != null;
    }

    private static <T> T read(Property<T> property, Class<T> clazz) {
        if (property == null) {
            return null;
        }
        try {
            return Property.as(property, AS_IS, clazz);
        } catch (IllegalVariableEvaluationException e) {
            throw new IllegalArgumentException("S3 storage proxy: invalid value, " + e.getMessage(), e);
        }
    }

    @Override
    public String toString() {
        return "S3ProxySettings[host=" + host + ", port=" + port + ", scheme=" + scheme + ", username=" + username + ", password=" + (password == null ? null : "****") + "]";
    }
}
