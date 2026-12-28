package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Archives and reads back through the real AWS SDK against a live S3-compatible server. Skipped unless
 * DRMQ_TEST_S3_ENDPOINT and DRMQ_TEST_S3_BUCKET are set (and AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, which the
 * SDK reads), e.g. a local MinIO or adobe/s3mock container.
 */
class RealS3ArchiveTest {

    @TempDir
    Path tempDir;

    private static final int MESSAGES = 40;

    @Test
    void archivedSegmentsRoundTripThroughARealS3Server() throws Exception {
        String endpoint = System.getenv("DRMQ_TEST_S3_ENDPOINT");
        String bucket = System.getenv("DRMQ_TEST_S3_BUCKET");
        Assumptions.assumeTrue(endpoint != null && bucket != null, "no S3 server configured");

        String topic = "t" + UUID.randomUUID().toString().substring(0, 8);
        BrokerConfig config = BrokerConfig.fromArgs(new String[]{
                "--id", "n", "--port", "9092", "--data-dir", tempDir.toString(),
                "--s3-archive-bucket", bucket, "--s3-archive-endpoint", endpoint,
                "--s3-max-restored-segments", "3"});
        config.setLogSegmentBytes(300);
        config.setLogRetentionMs(200);

        try (LogManager lm = new LogManager(config);
             S3Client probe = S3Client.builder().region(Region.of("us-east-1"))
                     .endpointOverride(URI.create(endpoint)).forcePathStyle(true).build()) {
            MessageStore store = new MessageStore(lm, config);
            for (int i = 0; i < MESSAGES; i++) {
                store.append(topic, ("payload-" + i).getBytes(), null, System.currentTimeMillis(), -1L);
            }
            int segments = lm.getAllSegments().get(topic).size();
            assertTrue(segments > 5, "premise: several segments, got " + segments);
            Thread.sleep(400);
            store.cleanupOldSegments();

            var listed = probe.listObjectsV2(ListObjectsV2Request.builder()
                    .bucket(bucket).prefix("archive/shared/" + topic + "/").build());
            assertEquals(segments - 1, listed.contents().size(), "every non-active segment is in the bucket");
            assertEquals(1, lm.getAllSegments().get(topic).size(), "only the active segment is still local");

            // Simulate a restart: nothing cached, then read the whole archived history back.
            var cache = MessageStore.class.getDeclaredField("messageCache");
            cache.setAccessible(true);
            ((java.util.Map<?, ?>) cache.get(store)).clear();

            List<StoredMessage> all = store.getMessages(topic, 0, 1000);
            assertEquals(MESSAGES, all.size());
            for (int i = 0; i < MESSAGES; i++) {
                assertEquals(i, all.get(i).getOffset());
                assertEquals("payload-" + i, all.get(i).getPayload().toStringUtf8());
            }
            assertTrue(lm.getAllSegments().get(topic).size() <= 4, "restored segments are capped (3 + active)");

            // A second pass archives again: segments already in the bucket must not be re-uploaded or lost.
            Thread.sleep(400);
            store.cleanupOldSegments();
            assertEquals(MESSAGES, store.getMessages(topic, 0, 1000).size());
            assertEquals(segments - 1, probe.listObjectsV2(ListObjectsV2Request.builder()
                    .bucket(bucket).prefix("archive/shared/" + topic + "/").build()).contents().size());
        }
    }
}
