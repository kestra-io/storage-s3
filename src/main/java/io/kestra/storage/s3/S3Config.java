package io.kestra.storage.s3;

import java.time.Duration;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;

import io.swagger.v3.oas.annotations.media.Schema;

public interface S3Config {

    Duration AWS_MIN_STS_ROLE_SESSION_DURATION = Duration.ofSeconds(900);

    @Schema(
        title = "The S3 bucket where to store internal objects."
    )
    @PluginProperty(group = "connection")
    String getBucket();

    @Schema(
        title = "AWS region with which the SDK should communicate."
    )
    @PluginProperty(group = "connection")
    String getRegion();

    @Schema(
        title = "The S3 endpoint URL to connect to.",
        description = "Leave unset for Amazon S3, where the default endpoint for the region is used. Set it to the endpoint URL of an S3-compatible object store to use that store instead."
    )
    @PluginProperty(group = "connection")
    String getEndpoint();

    @Schema(
        title = "Object Path (key) within S3 bucket to store data",
        description = "If set, we will end up using bucket/key path to store kestra data"
    )
    @PluginProperty(group = "advanced")
    String getPath();

    @Schema(
        title = "HTTP proxy used for all the calls to S3 and STS.",
        description = """
            The `type` must be `HTTP` for the proxy to be used (it defaults to `DIRECT`, i.e. no proxy; `SOCKS` is rejected), and an empty `address` also means no proxy. The `port` is required, and `username` and `password` must be set together (Basic authentication).
            The values are read as is from the server configuration, they are not rendered with Pebble, so use environment placeholders for secrets.
            When set, this proxy takes precedence over the JVM proxy flags and the `HTTP(S)_PROXY` environment variables, and a custom `endpoint` is proxied too.

            ```yaml
            kestra:
              storage:
                type: s3
                s3:
                  bucket: my-bucket
                  region: eu-west-1
                  proxy:
                    type: HTTP
                    address: proxy.example.com
                    port: 3128
                    username: kestra
                    password: ${S3_PROXY_PASSWORD}
            ```"""
    )
    @PluginProperty(group = "connection")
    ProxyConfiguration getProxy();

    @Schema(
        title = "Access Key Id in order to connect to AWS.",
        description = "If no connection is defined, we will use the `DefaultCredentialsProvider` to fetch the value."
    )
    @PluginProperty(secret = true, group = "connection")
    String getAccessKey();

    @Schema(
        title = "Secret Key Id in order to connect to AWS.",
        description = "If no connection is defined, we will use the `DefaultCredentialsProvider` to fetch the value."
    )
    @PluginProperty(secret = true, group = "connection")
    String getSecretKey();

    @Schema(
        title = "AWS STS Role.",
        description = "The Amazon Resource Name (ARN) of the role to assume. If set the task will use the `StsAssumeRoleCredentialsProvider`. Otherwise, the `StaticCredentialsProvider` will be used with the provided Access Key Id and Secret Key."
    )
    @PluginProperty(group = "advanced")
    String getStsRoleArn();

    @Schema(
        title = "AWS STS External Id.",
        description = " A unique identifier that might be required when you assume a role in another account. This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty(group = "advanced")
    String getStsRoleExternalId();

    @Schema(
        title = "AWS STS Session name. This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty(group = "advanced")
    String getStsRoleSessionName();

    @Schema(
        title = "The AWS STS endpoint with which the SDKClient should communicate."
    )
    @PluginProperty(group = "advanced")
    String getStsEndpointOverride();

    @Schema(
        title = "AWS STS Session duration.",
        description = "The duration of the role session (default: 15 minutes, i.e., PT15M). This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty
    java.time.Duration getStsRoleSessionDuration();

    @Schema(
        title = "Enable S3 Files compatibility mode.",
        description = "Enables bucket versioning on init() (required by S3 Files). " +
                      "Delete operations will purge all object versions and delete markers."
    )
    @PluginProperty(group = "advanced")
    boolean isS3FilesCompatible();

    boolean isForcePathStyle();
}
