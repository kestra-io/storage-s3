package io.kestra.storage.s3;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.commons.lang3.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.storages.FileAttributes;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.storages.StorageObject;

import io.swagger.v3.oas.annotations.Hidden;
import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotEmpty;
import lombok.*;
import lombok.extern.jackson.Jacksonized;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.crt.CRT;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.Download;
import software.amazon.awssdk.transfer.s3.model.DownloadRequest;
import software.amazon.awssdk.transfer.s3.model.UploadRequest;

import static io.kestra.core.utils.Rethrow.throwFunction;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Jacksonized
@Getter
@Plugin
@Plugin.Id("s3")
@Slf4j
public class S3Storage implements S3Config, StorageInterface {
    private static final Logger LOG = LoggerFactory.getLogger(S3Storage.class);
    private static final Pattern METADATA_KEY_WORD_SEPARATOR = Pattern.compile("_([a-z])");
    private static final Pattern UPPERCASE = Pattern.compile("([A-Z])");
    private static final int S3_MAX_DELETE_BATCH_SIZE = 1000;
    private static final int MAX_REPORTED_DELETE_ERRORS = 5;

    @NotEmpty
    private String bucket;
    private String region;
    private String endpoint;
    private String path;

    private ProxyConfiguration proxy;

    // Configuration for StaticCredentialsProvider
    private String accessKey;
    private String secretKey;

    // Configuration for AWS STS AssumeRole
    private String stsRoleArn;
    private String stsRoleExternalId;
    private String stsRoleSessionName;
    private String stsEndpointOverride;

    private boolean forcePathStyle;

    private boolean s3FilesCompatible;

    /**
     * Checks folder markers with a LIST instead of a HEAD when writing. Needed by servers such as SeaweedFS that keep answering 200 on a deleted marker,
     * but a LIST is priced higher than a HEAD on AWS and this check runs on every write.
     */
    private boolean listFolderMarkers;

    @Builder.Default
    private Duration stsRoleSessionDuration = AWS_MIN_STS_ROLE_SESSION_DURATION;

    @Hidden
    @Getter(AccessLevel.PRIVATE)
    private S3Client s3Client;

    @Hidden
    @Getter(AccessLevel.PRIVATE)
    private S3AsyncClient s3AsyncClient;

    // Shared by the credential providers, which do not close it
    @Hidden
    @Getter(AccessLevel.NONE)
    private StsClient stsClient;

    // Exchanges the web identity token through the proxy for the AssumeRole source credentials
    @Hidden
    @Getter(AccessLevel.NONE)
    private StsClient webIdentityStsClient;

    @Hidden
    @Getter(AccessLevel.NONE)
    private final AtomicBoolean crtShutdownRefAcquired = new AtomicBoolean(false);

    /**
     * {@inheritDoc}
     **/
    @Override
    public synchronized void init() throws IOException {
        if (crtShutdownRefAcquired.get()) {
            return;
        }

        // CRT's JVM shutdown hook tears down its event loops, so hold a ref until close() to let uploads finish during a graceful drain.
        CRT.acquireShutdownRef();
        crtShutdownRefAcquired.set(true);

        try {
            var proxy = S3ProxySettings.resolve(getProxy());
            this.webIdentityStsClient = S3ClientFactory.getWebIdentityStsClient(this, proxy);
            this.stsClient = S3ClientFactory.getStsClient(this, proxy, webIdentityStsClient);
            this.s3Client = S3ClientFactory.getS3Client(this, proxy, stsClient);
            this.s3AsyncClient = S3ClientFactory.getAsyncS3Client(this, proxy, stsClient);

            if (s3FilesCompatible) {
                enableBucketVersioning();
            }
        } catch (Exception e) {
            close();
            throw e;
        }
    }

    @Override
    public String getPath(String tenantId, URI uri) {
        String basePath = StorageInterface.super.getPath(tenantId, uri);
        if (path == null) {
            return basePath;
        }
        return path + (path.endsWith("/") ? basePath : "/" + basePath);
    }

    @Override
    public boolean exists(String tenantId, @Nullable String namespace, URI uri) {
        String path = getPath(tenantId, uri);
        return exists(path);
    }

    @Override
    public boolean existsInstanceResource(@Nullable String namespace, URI uri) {
        return exists(getPath(uri));
    }

    private boolean exists(String path) {
        if (path.endsWith("/")) {
            // a listing is used instead of a HEAD on the marker, as some S3-compatible servers keep answering 200 on a deleted folder marker
            return firstObjectUnder(path).isPresent();
        }
        try {
            HeadObjectRequest headObjectRequest = HeadObjectRequest.builder()
                .bucket(this.getBucket())
                .key(path)
                .build();
            s3Client.headObject(headObjectRequest);
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        }
    }

    @Override
    public InputStream get(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        return this.getWithMetadata(tenantId, namespace, uri).inputStream();
    }

    @Override
    public InputStream getInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        return this.getWithMetadata(getPath(uri)).inputStream();
    }

    @VisibleForTesting
    void createBucket() throws IOException {
        try {
            CreateBucketRequest request = CreateBucketRequest.builder().bucket(this.getBucket()).build();
            s3Client.createBucket(request);
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    @VisibleForTesting
    S3Client getS3ClientForTest() {
        return s3Client;
    }

    @Override
    public StorageObject getWithMetadata(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        return getWithMetadata(path);
    }

    private StorageObject getWithMetadata(String path) throws IOException {
        // a folder is never a readable file, and some S3-compatible servers answer a GET on it with a never-ending download
        if (path.endsWith("/")) {
            throw new FileNotFoundException("%s (Not Found)".formatted(path));
        }

        try (S3TransferManager transferManager = S3TransferManager.builder().s3Client(s3AsyncClient).build()) {
            GetObjectRequest request = GetObjectRequest.builder()
                .bucket(this.getBucket())
                .key(path)
                .overrideConfiguration(S3ClientFactory.userAgentRequestConfig())
                .build();

            Download<ResponseInputStream<GetObjectResponse>> download = transferManager.download(
                DownloadRequest.builder()
                    .getObjectRequest(request)
                    .responseTransformer(AsyncResponseTransformer.toBlockingInputStream())
                    .build()
            );
            ResponseInputStream<GetObjectResponse> result = download.completionFuture().get().result();
            InputStream resultInputStream = result;

            boolean isEmpty = result.response().contentLength() == 0;
            if (isEmpty) {
                result.close();
                resultInputStream = InputStream.nullInputStream();
            }

            return new StorageObject(
                MetadataUtils.toRetrievedMetadata(result.response().metadata()), resultInputStream
            );
        } catch (ExecutionException e) {
            if (e.getCause() instanceof S3Exception s3Exception && s3Exception.statusCode() == 404) {
                throw new FileNotFoundException();
            }
            // the CRT client may read the first part with a range, which some S3-compatible servers answer with a 416
            // on an empty object: an empty file is a valid one, as on the success path above
            if (e.getCause() instanceof S3Exception s3Exception && s3Exception.statusCode() == 416) {
                StorageObject empty = this.emptyObject(path);
                if (empty != null) {
                    return empty;
                }
            }
            throw new IOException(e);
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
    }

    @Nullable
    private StorageObject emptyObject(String path) throws IOException {
        try {
            HeadObjectResponse head = s3Client.headObject(
                HeadObjectRequest.builder().bucket(this.getBucket()).key(path).build()
            );
            if (head.contentLength() == null || head.contentLength() != 0) {
                return null;
            }
            log.debug("Empty object '{}' read through HEAD after a 416", path);
            return new StorageObject(MetadataUtils.toRetrievedMetadata(head.metadata()), InputStream.nullInputStream());
        } catch (NoSuchKeyException exception) {
            throw new FileNotFoundException();
        } catch (AwsServiceException | SdkClientException exception) {
            throw new IOException(exception);
        }
    }

    @Override
    public List<URI> allByPrefix(String tenantId, @Nullable String namespace, URI prefix, boolean includeDirectories) {
        String path = getPath(tenantId, prefix);
        return keysForPrefix(path, true, includeDirectories)
            .map(key -> createUri(prefix.getPath() + key.substring(path.length())))
            .toList();
    }

    @Override
    public List<FileAttributes> list(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        String prefix = path.endsWith("/") ? path : path + "/";
        try {
            List<FileAttributes> list = keysForPrefix(prefix, false, true)
                .map(throwFunction(this::getFileAttributes))
                .toList();
            if (list.isEmpty()) {
                // this will throw FileNotFound if there is no directory
                this.getAttributes(tenantId, namespace, uri);
            }
            return list;
        } catch (NoSuchKeyException exception) {
            throw new FileNotFoundException();
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    @Override
    public List<FileAttributes> listInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        String path = getPath(uri);
        String prefix = path.endsWith("/") ? path : path + "/";
        //in case uri is null, we need to search in the root ("")
        prefix = prefix.equals("/") ? "" : prefix;
        try {
            List<FileAttributes> list = keysForPrefix(prefix, false, true)
                .map(throwFunction(this::getFileAttributes))
                .toList();
            if (list.isEmpty()) {
                // this will throw FileNotFound if there is no directory
                this.getInstanceAttributes(namespace, uri);
            }
            return list;
        } catch (NoSuchKeyException exception) {
            throw new FileNotFoundException();
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    private Stream<String> keysForPrefix(String prefix, boolean recursive, boolean includeDirectories) {
        List<String> allKeys = new ArrayList<>();
        String continuationToken = null;

        do {
            var requestBuilder = ListObjectsV2Request.builder()
                .bucket(this.getBucket())
                .prefix(prefix);

            if (continuationToken != null) {
                requestBuilder.continuationToken(continuationToken);
            }

            var response = s3Client.listObjectsV2(requestBuilder.build());
            continuationToken = response.isTruncated() ? response.nextContinuationToken() : null;

            List<S3Object> contents = response.contents();

            contents.stream()
                .map(S3Object::key)
                .filter(key ->
                {
                    String relativeKey = key.substring(prefix.length());
                    return !relativeKey.isEmpty()
                        && !Objects.equals(key, prefix)
                        && !relativeKey.equals("/")
                        && (recursive || Path.of(relativeKey).getParent() == null)
                        && (includeDirectories || !relativeKey.endsWith("/"));
                })
                .forEach(allKeys::add);

        } while (continuationToken != null);

        return allKeys.stream();
    }

    @Override
    public FileAttributes getAttributes(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        return getAttributes(path);
    }

    @Override
    public FileAttributes getInstanceAttributes(@Nullable String namespace, URI uri) throws IOException {
        return getAttributes(getPath(uri));
    }

    private FileAttributes getAttributes(String path) throws IOException {
        if (path.endsWith("/")) {
            return getDirectoryAttributes(path);
        }
        try {
            return getFileAttributes(path);
        } catch (FileNotFoundException e) {
            return getDirectoryAttributes(path + "/");
        }
    }

    // With listFolderMarkers, a listing replaces the HEAD as some S3-compatible servers keep answering 200 on a deleted folder marker.
    private boolean markerExists(String marker) {
        if (listFolderMarkers) {
            // the marker sorts first among the keys sharing its prefix, so it is the first result if it exists
            return firstObjectUnder(marker).map(o -> o.key().equals(marker)).orElse(false);
        }
        try {
            s3Client.headObject(HeadObjectRequest.builder().bucket(this.getBucket()).key(marker).build());
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        }
    }

    private Optional<S3Object> firstObjectUnder(String directoryPath) {
        return s3Client.listObjectsV2(
            ListObjectsV2Request.builder()
                .bucket(this.getBucket())
                .prefix(directoryPath)
                .maxKeys(1)
                .build()
        ).contents().stream().findFirst();
    }

    // A listing is used instead of a HEAD on the marker, as some S3-compatible servers disagree with AWS on HEAD for folders.
    private FileAttributes getDirectoryAttributes(String directoryPath) throws IOException {
        try {
            var first = firstObjectUnder(directoryPath)
                .orElseThrow(() -> new FileNotFoundException(directoryPath + " (Not Found)"));
            return S3FileAttributes.builder()
                .fileName(Optional.ofNullable(Path.of(directoryPath).getFileName()).map(Path::toString).orElse("/"))
                .lastModified(first.lastModified())
                .isDirectory(true)
                .build();
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    private FileAttributes getFileAttributes(String path) throws IOException {
        try {
            HeadObjectRequest headObjectRequest = HeadObjectRequest.builder()
                .bucket(this.getBucket())
                .key(path)
                .build();
            S3FileAttributes.S3FileAttributesBuilder builder = S3FileAttributes.builder()
                .fileName(
                    Optional.ofNullable(Path.of(path).getFileName()).map(Path::toString)
                        .orElse("/")
                )
                .head(s3Client.headObject(headObjectRequest));
            if (path.endsWith("/")) {
                builder.isDirectory(true);
            }
            return builder
                .build();
        } catch (NoSuchKeyException exception) {
            throw new FileNotFoundException();
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    @Override
    public URI put(String tenantId, @Nullable String namespace, URI uri, StorageObject storageObject) throws IOException {
        String path = getPath(tenantId, uri);
        put(storageObject, path);
        return createUri(uri.getPath());
    }

    @Override
    public URI putInstanceResource(@Nullable String namespace, URI uri, StorageObject storageObject) throws IOException {
        String path = getPath(uri);
        put(storageObject, path);
        return createUri(uri.getPath());
    }

    private void put(StorageObject storageObject, String path) throws IOException {
        try (
            InputStream data = storageObject.inputStream();
            S3TransferManager transferManager = S3TransferManager.builder().s3Client(s3AsyncClient).build()
        ) {
            mkdirs(path);
            PutObjectRequest request = PutObjectRequest.builder()
                .bucket(this.getBucket())
                .key(path)
                .metadata(MetadataUtils.toStoredMetadata(storageObject.metadata()))
                .overrideConfiguration(S3ClientFactory.userAgentRequestConfig())
                .build();

            // Only use a known content length from a previous S3 GetObject response.
            // Do NOT use InputStream.available() as it is unreliable and may return 0
            // even when data is present, causing the S3 Transfer Manager to upload an empty object.
            Long contentLength = null;
            if (data instanceof ResponseInputStream<?> responseInputStream && responseInputStream.response() instanceof GetObjectResponse getObjectResponse) {
                contentLength = getObjectResponse.contentLength();
            }

            UploadRequest uploadRequest = UploadRequest.builder()
                .putObjectRequest(request)
                .requestBody(
                    AsyncRequestBody.fromInputStream(
                        data,
                        contentLength,
                        Executors.newSingleThreadExecutor()
                    )
                )
                .build();

            transferManager.upload(uploadRequest).completionFuture().get();

        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        } catch (ExecutionException | InterruptedException exception) {
            throw new RuntimeException(exception);
        }
    }

    @Override
    public boolean delete(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        FileAttributes fileAttributes;
        try {
            fileAttributes = getAttributes(tenantId, namespace, uri);
        } catch (FileNotFoundException e) {
            return false;
        }
        if (fileAttributes.getType() == FileAttributes.FileType.Directory) {
            deleteByPrefix(tenantId, namespace, uri.getPath().endsWith("/") ? uri : URI.create(uri + "/"));
        }

        return deleteSingleObject(getPath(tenantId, uri));
    }

    @Override
    public boolean deleteInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        FileAttributes fileAttributes;
        try {
            fileAttributes = getInstanceAttributes(namespace, uri);
        } catch (FileNotFoundException e) {
            return false;
        }
        String path = getPath(uri);
        if (fileAttributes.getType() == FileAttributes.FileType.Directory) {
            deleteByPrefix(null, uri.getPath().endsWith("/") ? path : path + "/");
        }

        return deleteSingleObject(path);
    }

    private boolean deleteSingleObject(String path) throws IOException {
        if (s3FilesCompatible) {
            return deleteAllVersions(path);
        }

        DeleteObjectRequest deleteRequest = DeleteObjectRequest.builder()
            .bucket(this.getBucket())
            .key(path)
            .build();

        return s3Client.deleteObject(deleteRequest).sdkHttpResponse().isSuccessful();
    }

    private void enableBucketVersioning() throws IOException {
        try {
            s3Client.putBucketVersioning(
                PutBucketVersioningRequest.builder()
                    .bucket(getBucket())
                    .versioningConfiguration(
                        VersioningConfiguration.builder()
                            .status(BucketVersioningStatus.ENABLED)
                            .build()
                    )
                    .build()
            );
        } catch (AwsServiceException e) {
            throw new IOException("Failed to enable versioning for S3 Files compatibility", e);
        }
    }

    private boolean deleteAllVersions(String key) throws IOException {
        try {
            List<ObjectIdentifier> toDelete = new ArrayList<>();
            String keyMarker = null;
            String versionIdMarker = null;

            do {
                ListObjectVersionsRequest.Builder builder = ListObjectVersionsRequest.builder()
                    .bucket(this.getBucket())
                    .prefix(key);

                if (keyMarker != null) {
                    builder.keyMarker(keyMarker);
                }
                if (versionIdMarker != null) {
                    builder.versionIdMarker(versionIdMarker);
                }

                ListObjectVersionsResponse response = s3Client.listObjectVersions(builder.build());
                keyMarker = response.nextKeyMarker();
                versionIdMarker = response.nextVersionIdMarker();

                for (ObjectVersion v : response.versions()) {
                    if (Objects.equals(v.key(), key)) {
                        toDelete.add(ObjectIdentifier.builder().key(v.key()).versionId(v.versionId()).build());
                        if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                            flushVersionBatch(toDelete);
                        }
                    }
                }
                for (DeleteMarkerEntry dm : response.deleteMarkers()) {
                    if (Objects.equals(dm.key(), key)) {
                        toDelete.add(ObjectIdentifier.builder().key(dm.key()).versionId(dm.versionId()).build());
                        if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                            flushVersionBatch(toDelete);
                        }
                    }
                }

            } while (keyMarker != null || versionIdMarker != null);

            flushVersionBatch(toDelete);
            return true;
        } catch (AwsServiceException e) {
            LOG.error("Failed to delete all versions for {}", key, e);
            return false;
        }
    }

    private void flushVersionBatch(List<ObjectIdentifier> batch) throws IOException {
        if (batch.isEmpty()) {
            return;
        }
        var result = s3Client.deleteObjects(
            DeleteObjectsRequest.builder()
                .bucket(this.getBucket())
                .delete(d -> d.objects(batch))
                .build()
        );
        checkDeleteErrors(result);
        batch.clear();
    }

    // DeleteObjects answers 200 even when some keys failed (access denied, object lock), the failures are only in the body
    private static void checkDeleteErrors(DeleteObjectsResponse result) throws IOException {
        if (result.errors().isEmpty()) {
            return;
        }
        var errors = result.errors();
        var details = errors.stream()
            .limit(MAX_REPORTED_DELETE_ERRORS)
            .map(e -> "%s (%s)".formatted(e.key(), e.code()))
            .collect(Collectors.joining(", "));
        var more = errors.size() > MAX_REPORTED_DELETE_ERRORS ? " and %d more".formatted(errors.size() - MAX_REPORTED_DELETE_ERRORS) : "";
        throw new IOException("Failed to delete %d object(s): %s%s".formatted(errors.size(), details, more));
    }

    @Override
    public URI createDirectory(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        createDirectory(path);
        return createUri(uri.getPath());
    }

    @Override
    public URI createInstanceDirectory(String namespace, URI uri) throws IOException {
        String path = getPath(uri);
        createDirectory(path);
        return createUri(uri.getPath());
    }

    private void createDirectory(String path) throws IOException {
        if (!Strings.CS.endsWith(path, "/")) {
            path += "/";
        }
        mkdirs(path);
        PutObjectRequest putRequest = PutObjectRequest.builder()
            .bucket(this.getBucket())
            .key(path)
            .build();
        s3Client.putObject(putRequest, RequestBody.empty());
    }

    private void mkdirs(String path) throws IOException {
        if (!path.endsWith("/")) {
            path = path.substring(0, path.lastIndexOf("/") + 1);
        }

        // folders written by external tools (mc mirror, aws s3 sync) have no marker, so check the marker itself, not what is under the folder
        if (markerExists(path)) {
            return;
        }

        String[] directories = path.split("/");
        StringBuilder aggregatedPath = new StringBuilder();
        try {
            // perform 1 put request per parent directory in the path
            for (String directory : directories) {
                aggregatedPath.append(directory).append("/");
                PutObjectRequest putRequest = PutObjectRequest.builder()
                    .bucket(this.getBucket())
                    .key(aggregatedPath.toString())
                    .build();
                try {
                    s3Client.putObject(putRequest, RequestBody.empty());
                } catch (AwsServiceException exception) {
                    // some S3-compatible servers (OVHcloud) answer 409 to concurrent writes of the same key; the empty marker exists either way
                    if (exception.statusCode() != 409) {
                        throw exception;
                    }
                    LOG.debug("Folder marker '{}' written concurrently, skipped", aggregatedPath);
                }
            }
        } catch (AwsServiceException | SdkClientException exception) {
            throw new IOException(exception);
        }
    }

    @Override
    public URI move(String tenantId, @Nullable String namespace, URI from, URI to) throws IOException {
        String source = getPath(tenantId, from);
        String dest = getPath(tenantId, to);
        try {
            FileAttributes attributes = getAttributes(tenantId, namespace, from);
            if (attributes.getType() == FileAttributes.FileType.Directory) {
                // without the trailing slash, a sibling sharing the name prefix (level1 and level12.yml) would be moved as well
                var sourcePrefix = source.endsWith("/") ? source : source + "/";
                var destPrefix = dest.endsWith("/") ? dest : dest + "/";
                String continuationToken = null;
                do {
                    ListObjectsV2Request.Builder listRequestBuilder = ListObjectsV2Request.builder()
                        .bucket(this.getBucket())
                        .prefix(sourcePrefix);
                    if (continuationToken != null) {
                        listRequestBuilder.continuationToken(continuationToken);
                    }

                    ListObjectsV2Response listResponse = s3Client.listObjectsV2(listRequestBuilder.build());
                    continuationToken = listResponse.isTruncated() ? listResponse.nextContinuationToken() : null;

                    List<S3Object> objects = listResponse.contents();
                    if (objects.isEmpty() && continuationToken == null) {
                        throw new FileNotFoundException(to + " (Not Found)");
                    }

                    for (S3Object object : objects) {
                        String newKey = destPrefix + object.key().substring(sourcePrefix.length());
                        move(object.key(), newKey);
                    }

                } while (continuationToken != null);
            } else {
                move(source, dest);
            }

            return createUri(to.getPath());
        } catch (AwsServiceException | SdkClientException exception) {
            throw new IOException(exception);
        }
    }

    private void move(String oldKey, String newKey) throws IOException {
        if (oldKey.endsWith("/")) {
            // some S3-compatible servers fail to copy a folder marker, so it is recreated instead
            s3Client.putObject(
                PutObjectRequest.builder().bucket(this.getBucket()).key(newKey).build(),
                RequestBody.empty()
            );
        } else {
            CopyObjectRequest copyRequest = CopyObjectRequest.builder()
                .sourceBucket(this.getBucket())
                .sourceKey(oldKey)
                .destinationBucket(this.getBucket())
                .destinationKey(newKey)
                .build();
            s3Client.copyObject(copyRequest);
        }

        deleteSingleObject(oldKey);
    }

    @Override
    public List<URI> deleteByPrefix(String tenantId, @Nullable String namespace, URI storagePrefix) throws IOException {
        String path = getPath(tenantId, storagePrefix);
        return deleteByPrefix(tenantId, path);
    }

    private List<URI> deleteByPrefix(String tenantId, String path) throws IOException {
        if (s3FilesCompatible) {
            return deleteByPrefixVersioned(tenantId, path);
        }
        var deleted = new ArrayList<URI>();
        try {
            String continuationToken = null;
            do {
                var listRequest = ListObjectsV2Request.builder()
                    .bucket(this.getBucket())
                    .prefix(path)
                    // DeleteObjects is limited to 1000 keys per call, so one page is one batch
                    .maxKeys(S3_MAX_DELETE_BATCH_SIZE);
                if (continuationToken != null) {
                    listRequest.continuationToken(continuationToken);
                }

                var listResponse = s3Client.listObjectsV2(listRequest.build());
                continuationToken = listResponse.isTruncated() ? listResponse.nextContinuationToken() : null;

                var keys = listResponse.contents().stream()
                    .map(S3Object::key)
                    .map(key -> ObjectIdentifier.builder().key(key).build())
                    .toList();

                if (keys.isEmpty()) {
                    continue;
                }
                var result = s3Client.deleteObjects(
                    DeleteObjectsRequest.builder()
                        .bucket(this.getBucket())
                        .delete(builder -> builder.objects(keys))
                        .build()
                );
                checkDeleteErrors(result);

                result.deleted().stream()
                    .map(DeletedObject::key)
                    .map(k -> (k.endsWith("/")) ? k.substring(0, k.length() - 1) : k)
                    .map(k -> createUri(removeTenant(tenantId, k)))
                    .forEach(deleted::add);
            } while (continuationToken != null);

            return deleted;
        } catch (AwsServiceException exception) {
            throw new IOException(exception);
        }
    }

    private List<URI> deleteByPrefixVersioned(String tenantId, String path) throws IOException {
        try {
            List<ObjectIdentifier> toDelete = new ArrayList<>();
            Set<String> flushedKeys = new LinkedHashSet<>();

            String keyMarker = null;
            String versionIdMarker = null;

            do {
                ListObjectVersionsRequest.Builder builder = ListObjectVersionsRequest.builder()
                    .bucket(this.getBucket())
                    .prefix(path);

                if (keyMarker != null) {
                    builder.keyMarker(keyMarker);
                }
                if (versionIdMarker != null) {
                    builder.versionIdMarker(versionIdMarker);
                }

                ListObjectVersionsResponse response = s3Client.listObjectVersions(builder.build());
                keyMarker = response.nextKeyMarker();
                versionIdMarker = response.nextVersionIdMarker();

                for (ObjectVersion v : response.versions()) {
                    toDelete.add(ObjectIdentifier.builder().key(v.key()).versionId(v.versionId()).build());
                    flushedKeys.add(v.key());
                    if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                        flushVersionBatch(toDelete);
                    }
                }
                for (DeleteMarkerEntry dm : response.deleteMarkers()) {
                    toDelete.add(ObjectIdentifier.builder().key(dm.key()).versionId(dm.versionId()).build());
                    flushedKeys.add(dm.key());
                    if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                        flushVersionBatch(toDelete);
                    }
                }
            } while (keyMarker != null || versionIdMarker != null);

            flushVersionBatch(toDelete);

            return flushedKeys.stream()
                .map(k -> (k.endsWith("/")) ? k.substring(0, k.length() - 1) : k)
                .map(k -> createUri(removeTenant(tenantId, k)))
                .toList();
        } catch (AwsServiceException e) {
            throw new IOException(e);
        }
    }

    private static String removeTenant(String tenantId, String k) {
        return tenantId == null ? "/" + k : k.replaceFirst(tenantId, "");
    }

    private static URI createUri(String key) {
        try {
            return new URI("kestra", "", key.startsWith("/") ? key : "/" + key, null, null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid Kestra storage path: " + key, e);
        }
    }

    @Override
    public List<URI> purgeByLastModified(String tenantId, @Nullable String namespace, URI prefix,
        @Nullable Instant startDate, @Nullable Instant endDate, boolean dryRun) throws IOException {
        var path = getPath(tenantId, prefix);
        var normalizedPrefix = path.endsWith("/") ? path : "%s/".formatted(path);
        if (normalizedPrefix.equals("/")) {
            normalizedPrefix = "";
        }

        try {
            if (s3FilesCompatible) {
                return purgeVersionsByLastModified(normalizedPrefix, prefix.getPath(), startDate, endDate, dryRun);
            }

            var matched = new ArrayList<URI>();
            String continuationToken = null;
            do {
                var requestBuilder = ListObjectsV2Request.builder()
                    .bucket(this.getBucket())
                    .prefix(normalizedPrefix)
                    .maxKeys(S3_MAX_DELETE_BATCH_SIZE);
                if (continuationToken != null) {
                    requestBuilder.continuationToken(continuationToken);
                }

                var response = s3Client.listObjectsV2(requestBuilder.build());
                continuationToken = response.isTruncated() ? response.nextContinuationToken() : null;

                var deleteList = new ArrayList<ObjectIdentifier>();
                for (var object : response.contents()) {
                    if (!object.key().endsWith("/") && isInWindow(object.lastModified(), startDate, endDate)) {
                        matched.add(purgedUri(prefix.getPath(), normalizedPrefix, object.key()));
                        deleteList.add(ObjectIdentifier.builder().key(object.key()).build());
                    }
                }

                if (!dryRun) {
                    flushVersionBatch(deleteList);
                }
            } while (continuationToken != null);

            return matched;
        } catch (AwsServiceException | SdkClientException e) {
            throw new IOException("Failed to purge objects under %s.".formatted(prefix), e);
        }
    }

    private List<URI> purgeVersionsByLastModified(String normalizedPrefix, String uriPrefix,
        @Nullable Instant startDate, @Nullable Instant endDate, boolean dryRun) throws IOException {
        var toDelete = new ArrayList<ObjectIdentifier>();
        var matchedKeys = new LinkedHashSet<String>();
        String keyMarker = null;
        String versionIdMarker = null;

        do {
            var builder = ListObjectVersionsRequest.builder()
                .bucket(this.getBucket())
                .prefix(normalizedPrefix);
            if (keyMarker != null) {
                builder.keyMarker(keyMarker);
            }
            if (versionIdMarker != null) {
                builder.versionIdMarker(versionIdMarker);
            }

            var response = s3Client.listObjectVersions(builder.build());
            keyMarker = response.nextKeyMarker();
            versionIdMarker = response.nextVersionIdMarker();

            // A key's latest entry comes first in the listing, so the key is matched before its older versions are seen.
            for (var version : response.versions()) {
                if (!version.key().endsWith("/") && Boolean.TRUE.equals(version.isLatest())
                    && isInWindow(version.lastModified(), startDate, endDate)) {
                    matchedKeys.add(version.key());
                }
            }
            for (var marker : response.deleteMarkers()) {
                if (!marker.key().endsWith("/") && Boolean.TRUE.equals(marker.isLatest())
                    && isInWindow(marker.lastModified(), startDate, endDate)) {
                    matchedKeys.add(marker.key());
                }
            }

            if (dryRun) {
                continue;
            }
            for (var version : response.versions()) {
                if (matchedKeys.contains(version.key())) {
                    toDelete.add(ObjectIdentifier.builder().key(version.key()).versionId(version.versionId()).build());
                    if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                        flushVersionBatch(toDelete);
                    }
                }
            }
            for (var marker : response.deleteMarkers()) {
                if (matchedKeys.contains(marker.key())) {
                    toDelete.add(ObjectIdentifier.builder().key(marker.key()).versionId(marker.versionId()).build());
                    if (toDelete.size() >= S3_MAX_DELETE_BATCH_SIZE) {
                        flushVersionBatch(toDelete);
                    }
                }
            }
        } while (keyMarker != null || versionIdMarker != null);

        flushVersionBatch(toDelete);

        return matchedKeys.stream()
            .map(key -> purgedUri(uriPrefix, normalizedPrefix, key))
            .toList();
    }

    private static boolean isInWindow(Instant lastModified, @Nullable Instant startDate, @Nullable Instant endDate) {
        return (startDate == null || !lastModified.isBefore(startDate))
            && (endDate == null || !lastModified.isAfter(endDate));
    }

    private URI purgedUri(String uriPrefix, String normalizedPrefix, String key) {
        var separator = uriPrefix.endsWith("/") ? "" : "/";
        return createUri("%s%s%s".formatted(uriPrefix, separator, key.substring(normalizedPrefix.length())));
    }

    @Override
    public synchronized void close() {
        if (this.s3Client != null) {
            try {
                this.s3Client.close();
            } catch (Exception e) {
                LOG.warn("Failed to close S3Storage", e);
            }
        }

        if (this.s3AsyncClient != null) {
            try {
                this.s3AsyncClient.close();
            } catch (Exception e) {
                LOG.warn("Failed to close S3Storage", e);
            }
        }

        if (this.stsClient != null) {
            try {
                this.stsClient.close();
            } catch (Exception e) {
                LOG.warn("Failed to close the STS client", e);
            }
        }

        if (this.webIdentityStsClient != null) {
            try {
                this.webIdentityStsClient.close();
            } catch (Exception e) {
                LOG.warn("Failed to close the web identity STS client", e);
            }
        }

        if (crtShutdownRefAcquired.compareAndSet(true, false)) {
            CRT.releaseShutdownRef();
        }
    }
}
