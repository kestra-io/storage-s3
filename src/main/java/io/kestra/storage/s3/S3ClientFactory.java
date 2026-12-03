package io.kestra.storage.s3;

import java.net.URI;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;

import jakarta.annotation.Nullable;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ContainerCredentialsProvider;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.auth.credentials.InstanceProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider;
import software.amazon.awssdk.core.SdkSystemSetting;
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

    /**
     * Builds the STS client shared by the credential providers, or {@code null} when none needs one. The caller owns it and must close it:
     * the credential providers do not close the client they are given.
     */
    @Nullable
    public static StsClient getStsClient(final S3Config s3Config) {
        var proxy = S3ProxySettings.resolve(s3Config.getProxy());
        if (StringUtils.isNotEmpty(s3Config.getStsRoleArn())) {
            return stsClient(s3Config, proxy);
        }
        if (!hasStaticCredentials(s3Config) && proxy.isPresent() && hasWebIdentity()) {
            return stsClient(s3Config, proxy);
        }
        return null;
    }

    public static S3Client getS3Client(final S3Config s3Config, @Nullable final StsClient stsClient) {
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
            .credentialsProvider(getCredentials(s3Config, stsClient))
            .build();
    }

    public static S3AsyncClient getAsyncS3Client(final S3Config s3Config, @Nullable final StsClient stsClient) {
        var proxy = S3ProxySettings.resolve(s3Config.getProxy());

        S3CrtAsyncClientBuilder clientBuilder = S3AsyncClient.crtBuilder();
        if (proxy.isPresent()) {
            clientBuilder.httpConfiguration(crtHttpConfiguration(proxy.get()));
        }

        if (s3Config.getEndpoint() != null) {
            clientBuilder.endpointOverride(URI.create(s3Config.getEndpoint()));
        }

        if (s3Config.getRegion() != null) {
            clientBuilder.region(Region.of(s3Config.getRegion()));
        }

        return clientBuilder
            .forcePathStyle(s3Config.isForcePathStyle())
            .credentialsProvider(getCredentials(s3Config, stsClient))
            .build();
    }

    private static SdkHttpClient apacheHttpClient(final Optional<S3ProxySettings> proxy) {
        var builder = ApacheHttpClient.builder();
        if (proxy.isPresent()) {
            builder.proxyConfiguration(apacheProxy(proxy.get()));
        }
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
     * @param stsClient The shared STS client, non-null when STS is needed (AssumeRole, or web identity through a proxy).
     * @return a new {@link AwsCredentialsProvider}.
     */
    private static AwsCredentialsProvider getCredentials(final S3Config config, @Nullable final StsClient stsClient) {
        // StsAssumeRoleCredentialsProvider
        if (StringUtils.isNotEmpty(config.getStsRoleArn())) {
            return stsAssumeRoleCredentialsProvider(config, stsClient);
        }

        // StaticCredentialsProvider
        if (hasStaticCredentials(config)) {
            return staticCredentialsProvider(config);
        }

        // The DefaultCredentialsProvider builds its own STS client for web identity (EKS IRSA), which would bypass the explicit proxy.
        // The chain below is the default one (sdk 2.42.0) with the web identity provider swapped for the proxied one, and without the
        // DefaultCredentialsProvider as a last resort: it would retry web identity unproxied if the proxied call fails.
        if (stsClient != null) {
            return AwsCredentialsProviderChain.of(
                SystemPropertyCredentialsProvider.create(),
                EnvironmentVariableCredentialsProvider.create(),
                StsWebIdentityTokenFileCredentialsProvider.builder().stsClient(stsClient).build(),
                ProfileCredentialsProvider.create(),
                ContainerCredentialsProvider.builder().build(),
                InstanceProfileCredentialsProvider.builder().build()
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
    private static boolean hasStaticCredentials(final S3Config config) {
        return StringUtils.isNotEmpty(config.getAccessKey()) && StringUtils.isNotEmpty(config.getSecretKey());
    }

    // Same resolution as the SDK: environment variables and aws.webIdentityTokenFile / aws.roleArn system properties
    private static boolean hasWebIdentity() {
        return SdkSystemSetting.AWS_WEB_IDENTITY_TOKEN_FILE.getStringValue().isPresent()
            && SdkSystemSetting.AWS_ROLE_ARN.getStringValue().isPresent();
    }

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
     * @param stsClient The shared STS client.
     * @return a new {@link StsAssumeRoleCredentialsProvider}.
     */
    private static StsAssumeRoleCredentialsProvider stsAssumeRoleCredentialsProvider(final S3Config config, final StsClient stsClient) {
        String roleSessionName = config.getStsRoleSessionName();
        roleSessionName = roleSessionName != null ? roleSessionName : "kestra-storage-s3-" + System.currentTimeMillis();

        final AssumeRoleRequest assumeRoleRequest = AssumeRoleRequest.builder()
            .roleArn(config.getStsRoleArn())
            .roleSessionName(roleSessionName)
            .durationSeconds((int) config.getStsRoleSessionDuration().toSeconds())
            .externalId(config.getStsRoleExternalId())
            .build();

        return StsAssumeRoleCredentialsProvider.builder()
            .stsClient(stsClient)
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
        if (proxy.isPresent()) {
            builder.httpClientBuilder(serviceDefaults -> apacheHttpClient(proxy));
        }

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
