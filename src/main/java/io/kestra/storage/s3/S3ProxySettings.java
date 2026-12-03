package io.kestra.storage.s3;

import java.net.Proxy;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.property.PropertyContext;

/**
 * Proxy settings resolved from the server configuration, which has no RunContext: the values are read as is.
 */
record S3ProxySettings(String host, int port, String scheme, String username, String password) {

    private static final Logger LOG = LoggerFactory.getLogger(S3ProxySettings.class);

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

        var rType = read("type", proxy.getType(), Proxy.Type.class);
        var rAddress = read("address", proxy.getAddress(), String.class);
        if (rType == null || rType == Proxy.Type.DIRECT || StringUtils.isBlank(rAddress)) {
            if (!StringUtils.isBlank(rAddress)) {
                // host and port only: never the credentials
                var rPort = read("port", proxy.getPort(), Integer.class);
                LOG.warn("S3 storage proxy ignored: type is DIRECT, set type: HTTP to use {}:{}", rAddress.trim(), rPort);
            }
            return Optional.empty();
        }
        if (rType == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("S3 storage proxy: only HTTP proxies are supported, got SOCKS");
        }

        var rPort = read("port", proxy.getPort(), Integer.class);
        if (rPort == null || rPort < 1 || rPort > 65535) {
            throw new IllegalArgumentException("S3 storage proxy: port is required when address is set, and must be between 1 and 65535");
        }

        var rUsername = read("username", proxy.getUsername(), String.class);
        var rPassword = read("password", proxy.getPassword(), String.class);
        if (StringUtils.isEmpty(rUsername) != StringUtils.isEmpty(rPassword)) {
            throw new IllegalArgumentException("S3 storage proxy: username and password must be set together");
        }

        return Optional.of(
            new S3ProxySettings(
                rAddress.trim(), rPort, "http", StringUtils.defaultIfEmpty(rUsername, null), StringUtils.defaultIfEmpty(rPassword, null)
            )
        );
    }

    boolean hasCredentials() {
        return username != null;
    }

    private static <T> T read(String field, Property<T> property, Class<T> clazz) {
        if (property == null) {
            return null;
        }
        try {
            return Property.as(property, AS_IS, clazz);
        } catch (IllegalVariableEvaluationException e) {
            // no cause for the password: the parser message may echo the value
            var message = "S3 storage proxy: invalid " + field + ", expected " + expected(clazz);
            throw "password".equals(field) ? new IllegalArgumentException(message) : new IllegalArgumentException(message, e);
        }
    }

    private static String expected(Class<?> clazz) {
        if (clazz.isEnum()) {
            return "one of " + Arrays.toString(clazz.getEnumConstants());
        }
        return Integer.class.equals(clazz) ? "an integer" : "a string";
    }

    @Override
    public String toString() {
        return "S3ProxySettings[host=" + host + ", port=" + port + ", scheme=" + scheme + ", username=" + username + ", password=" + (password == null ? null : "****") + "]";
    }
}
