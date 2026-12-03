package io.kestra.storage.s3;

import java.net.URI;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;
import software.amazon.awssdk.services.s3.crt.S3CrtHttpConfiguration;
import software.amazon.awssdk.services.s3.crt.S3CrtProxyConfiguration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.auth.StsWebIdentityTokenFileCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

public final class S3ClientFactory {

    public static S3Client getS3Client(final S3Config s3Config) {
        var proxy = S3ProxySettings.resolve(s3Config.getProxy());

        S3ClientBuilder clientBuilder = S3Client
            .builder()
            // Use the httpClientBuilder to delegate the lifecycle management of the HTTP client to the AWS SDK
            .httpClientBuilder(serviceDefaults -> apacheHttpClient(proxy));

        if (s3Config.getEndpoint() != null) {
            clientBuilder.endpointOverride(URI.create(s3Config.getEndpoint()));
        }

        if (s3Config.getRegion() != null) {
            clientBuilder.region(Region.of(s3Config.getRegion()));
        }

        return clientBuilder
            .forcePathStyle(s3Config.isForcePathStyle())
            .credentialsProvider(getCredentials(s3Config, proxy))
            .build();
    }

    public static S3AsyncClient getAsyncS3Client(final S3Config s3Config) {
        var proxy = S3ProxySettings.resolve(s3Config.getProxy());

        S3CrtAsyncClientBuilder clientBuilder = S3AsyncClient.crtBuilder();
        proxy.ifPresent(settings -> clientBuilder.httpConfiguration(crtHttpConfiguration(settings)));

        if (s3Config.getEndpoint() != null) {
            clientBuilder.endpointOverride(URI.create(s3Config.getEndpoint()));
        }

        if (s3Config.getRegion() != null) {
            clientBuilder.region(Region.of(s3Config.getRegion()));
        }

        return clientBuilder
            .forcePathStyle(s3Config.isForcePathStyle())
            .credentialsProvider(getCredentials(s3Config, proxy))
            .build();
    }

    private static SdkHttpClient apacheHttpClient(final Optional<S3ProxySettings> proxy) {
        var builder = ApacheHttpClient.builder();
        proxy.ifPresent(settings -> builder.proxyConfiguration(apacheProxy(settings)));
        return builder.build();
    }

    private static ProxyConfiguration apacheProxy(final S3ProxySettings settings) {
        var builder = ProxyConfiguration.builder()
            .endpoint(URI.create(settings.scheme() + "://" + settings.host() + ":" + settings.port()))
            // the explicit proxy wins over the JVM flags and the HTTP(S)_PROXY variables
            .useSystemPropertyValues(false)
            .useEnvironmentVariableValues(false);
        if (settings.hasCredentials()) {
            builder.username(settings.username())
                .password(settings.password())
                .preemptiveBasicAuthenticationEnabled(true);
        }
        return builder.build();
    }

    private static S3CrtHttpConfiguration crtHttpConfiguration(final S3ProxySettings settings) {
        var proxy = S3CrtProxyConfiguration.builder()
            .host(settings.host())
            .port(settings.port())
            .scheme(settings.scheme())
            .username(settings.username())
            .password(settings.password())
            .useSystemPropertyValues(false)
            .useEnvironmentVariableValues(false)
            .build();
        return S3CrtHttpConfiguration.builder().proxyConfiguration(proxy).build();
    }

    /**
     * Factory method for constructing a new {@link AwsCredentialsProvider} for the given config. If no specific
     * credential provider can be resolved from the given config, then a new {@link DefaultCredentialsProvider} is returned.
     *
     * @param config The S3Config.
     * @param proxy  The resolved proxy, applied to the STS calls.
     * @return a new {@link AwsCredentialsProvider}.
     */
    private static AwsCredentialsProvider getCredentials(final S3Config config, final Optional<S3ProxySettings> proxy) {
        // StsAssumeRoleCredentialsProvider
        if (StringUtils.isNotEmpty(config.getStsRoleArn())) {
            return stsAssumeRoleCredentialsProvider(config, proxy);
        }

        // StaticCredentialsProvider
        if (
            StringUtils.isNotEmpty(config.getAccessKey()) &&
                StringUtils.isNotEmpty(config.getSecretKey())
        ) {
            return staticCredentialsProvider(config);
        }

        // The DefaultCredentialsProvider builds its own STS client for web identity (EKS IRSA), which would bypass the explicit proxy.
        if (proxy.isPresent() && StringUtils.isNotEmpty(System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE")) && StringUtils.isNotEmpty(System.getenv("AWS_ROLE_ARN"))) {
            return AwsCredentialsProviderChain.of(
                SystemPropertyCredentialsProvider.create(),
                EnvironmentVariableCredentialsProvider.create(),
                StsWebIdentityTokenFileCredentialsProvider.builder().stsClient(stsClient(config, proxy)).build(),
                DefaultCredentialsProvider.builder().build()
            );
        }

        // Otherwise, use DefaultCredentialsProvider
        return DefaultCredentialsProvider.builder().build();
    }

    /**
     * Factory method for constructing a new {@link StaticCredentialsProvider} for the given config.
     *
     * @param config The S3Config.
     * @return a new {@link StaticCredentialsProvider}.
     */
    private static StaticCredentialsProvider staticCredentialsProvider(final S3Config config) {
        final AwsCredentials credentials = AwsBasicCredentials.create(
            config.getAccessKey(),
            config.getSecretKey()
        );
        return StaticCredentialsProvider.create(credentials);
    }

    /**
     * Factory method for constructing a new {@link StsAssumeRoleCredentialsProvider} for the given config.
     *
     * @param config The S3Config.
     * @param proxy  The resolved proxy.
     * @return a new {@link StsAssumeRoleCredentialsProvider}.
     */
    private static StsAssumeRoleCredentialsProvider stsAssumeRoleCredentialsProvider(final S3Config config, final Optional<S3ProxySettings> proxy) {
        String roleSessionName = config.getStsRoleSessionName();
        roleSessionName = roleSessionName != null ? roleSessionName : "kestra-storage-s3-" + System.currentTimeMillis();

        final AssumeRoleRequest assumeRoleRequest = AssumeRoleRequest.builder()
            .roleArn(config.getStsRoleArn())
            .roleSessionName(roleSessionName)
            .durationSeconds((int) config.getStsRoleSessionDuration().toSeconds())
            .externalId(config.getStsRoleExternalId())
            .build();

        return StsAssumeRoleCredentialsProvider.builder()
            .stsClient(stsClient(config, proxy))
            .refreshRequest(assumeRoleRequest)
            .build();
    }

    /**
     * Factory method for constructing a new {@link StsClient} for the given config.
     *
     * @param config The S3Config.
     * @param proxy  The resolved proxy.
     * @return a new {@link StsClient}.
     */
    private static StsClient stsClient(final S3Config config, final Optional<S3ProxySettings> proxy) {
        StsClientBuilder builder = StsClient.builder();
        proxy.ifPresent(settings -> builder.httpClientBuilder(serviceDefaults -> apacheHttpClient(proxy)));

        final String stsEndpointOverride = config.getStsEndpointOverride();
        if (stsEndpointOverride != null) {
            builder.applyMutation(
                stsClientBuilder -> stsClientBuilder.endpointOverride(URI.create(stsEndpointOverride))
            );
        }

        final String regionString = config.getRegion();
        if (regionString != null) {
            builder.applyMutation(
                stsClientBuilder -> stsClientBuilder.region(Region.of(regionString))
            );
        }
        return builder.build();
    }
}
