package io.kestra.storage.s3;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.ApiName;
import software.amazon.awssdk.core.client.config.SdkAdvancedClientOption;
import software.amazon.awssdk.services.s3.S3Client;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

class S3ClientFactoryTest {
    @Test
    void syncClientCarriesPluginUserAgent() {
        var config = S3Storage.builder()
            .bucket("bucket")
            .region("us-east-1")
            .endpoint("http://localhost:9000")
            .accessKey("access")
            .secretKey("secret")
            .build();

        try (S3Client client = S3ClientFactory.getS3Client(config, Optional.empty(), null)) {
            var suffix = client.serviceClientConfiguration()
                .overrideConfiguration()
                .advancedOption(SdkAdvancedClientOption.USER_AGENT_SUFFIX)
                .orElseThrow();
            assertThat(suffix, startsWith("kestra-storage-s3/"));
        }
    }

    @Test
    void requestConfigCarriesPluginUserAgent() {
        var apiNames = S3ClientFactory.userAgentRequestConfig().apiNames();

        assertThat(apiNames.stream().map(ApiName::name).toList(), contains("kestra-storage-s3"));
        assertThat(apiNames.getFirst().version(), equalTo("dev"));
    }
}
