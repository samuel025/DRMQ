package com.drmq.broker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class BrokerConfigTest {

    @Test
    public void testConfigPropertiesLoading(@TempDir Path tempDir) throws IOException {
        File propsFile = tempDir.resolve("test.properties").toFile();
        try (FileWriter writer = new FileWriter(propsFile)) {
            writer.write("port=9095\n");
            writer.write("data.dir=/tmp/drmq\n");
            writer.write("s3.archive.bucket=my-test-bucket\n");
            writer.write("raft.compact.threshold=5000\n");
        }

        String[] args = {
                "--config", propsFile.getAbsolutePath(),
                "--id", "node-5",
                "--port", "9099" // CLI override
        };

        BrokerConfig config = BrokerConfig.fromArgs(args);

        assertEquals("node-5", config.getNodeId(), "CLI should set id");
        assertEquals(9099, config.getPort(), "CLI port should override properties file port");
        assertEquals("/tmp/drmq", config.getDataDir(), "Should load data.dir from properties");
        assertEquals("my-test-bucket", config.getS3ArchiveBucket(), "Should load s3 bucket from properties");
        assertEquals(5000L, config.getRaftCompactThreshold(), "Should load raft threshold from properties");
    }

    @org.junit.jupiter.api.Test
    void s3TimeoutAndRestoredSegmentLimitCanBeConfigured() {
        BrokerConfig defaults = BrokerConfig.fromArgs(new String[]{"--id", "n", "--port", "9092"});
        org.junit.jupiter.api.Assertions.assertEquals(120_000, defaults.getS3TimeoutMs());
        org.junit.jupiter.api.Assertions.assertEquals(16, defaults.getS3MaxRestoredSegments());

        BrokerConfig custom = BrokerConfig.fromArgs(new String[]{"--id", "n", "--port", "9092",
                "--s3-timeout-ms", "5000", "--s3-max-restored-segments", "3"});
        org.junit.jupiter.api.Assertions.assertEquals(5_000, custom.getS3TimeoutMs());
        org.junit.jupiter.api.Assertions.assertEquals(3, custom.getS3MaxRestoredSegments());
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> BrokerConfig.fromArgs(new String[]{"--id", "n", "--port", "9092", "--s3-timeout-ms", "0"}));
    }
}
