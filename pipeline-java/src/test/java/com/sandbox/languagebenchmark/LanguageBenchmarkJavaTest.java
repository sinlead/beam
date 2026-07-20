package com.sandbox.languagebenchmark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import com.google.api.services.bigquery.model.TableRow;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;

/**
 * DirectRunner-only tests for the Validate/Encrypt DoFns -- no cloud
 * credentials needed, mirrors tests/test_throughput_benchmark_pipeline.py's
 * coverage on the Python side. JUnit4 because Beam's TestPipeline/PAssert
 * require a JUnit4 @Rule to track that run() was actually invoked.
 */
public class LanguageBenchmarkJavaTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static Map<String, String> validAttributes() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("run_id", "run-language-benchmark-test");
    attributes.put("size_tier", "10KB");
    attributes.put("message_size_bytes", "10240");
    attributes.put("message_index", "1");
    attributes.put("message_count", "1");
    attributes.put("published_at", Instant.now().toString());
    return attributes;
  }

  private static byte[] payloadOfSize(int size) {
    byte[] data = new byte[size];
    for (int i = 0; i < size; i++) {
      data[i] = (byte) (i % 256);
    }
    return data;
  }

  private static String expectedHash(byte[] data) throws Exception {
    StringBuilder hex = new StringBuilder(data.length * 2);
    for (byte b : data) {
      hex.append(String.format("%02x", b));
    }
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    byte[] result = digest.digest(hex.toString().getBytes(StandardCharsets.UTF_8));
    StringBuilder out = new StringBuilder(result.length * 2);
    for (byte b : result) {
      out.append(String.format("%02x", b));
    }
    return out.toString();
  }

  @Test
  public void validMessageProducesOneRowWithLanguageTagAndNoRawPayload() throws Exception {
    byte[] data = payloadOfSize(10_240);
    Map<String, String> attributes = validAttributes();
    PubsubMessage message = new PubsubMessage(data, attributes);
    String expectedHash = expectedHash(data);

    PCollection<PubsubMessage> input = pipeline.apply(Create.of(message));
    PCollection<LanguageBenchmarkJava.ValidatedMessage> validated =
        input.apply(ParDo.of(new LanguageBenchmarkJava.ValidateBenchmarkPayloadFn()));
    PCollection<TableRow> rows =
        validated.apply(ParDo.of(new LanguageBenchmarkJava.EncryptBenchmarkPayloadFn()));

    PAssert.that(rows)
        .satisfies(
            iterable -> {
              int count = 0;
              for (TableRow row : iterable) {
                count++;
                assertEquals("JAVA", row.get("language"));
                assertEquals("run-language-benchmark-test", row.get("run_id"));
                assertEquals("10KB", row.get("size_tier"));
                assertEquals(expectedHash, row.get("hash_value"));
                assertEquals(1L, ((Number) row.get("worker_count")).longValue());
                assertNull(row.get("payload"));
              }
              assertEquals(1, count);
              return null;
            });
    pipeline.run();
  }

  @Test
  public void invalidMessageIsSilentlyDropped() {
    byte[] data = payloadOfSize(10_240);
    Map<String, String> attributes = validAttributes();
    attributes.put("message_size_bytes", "999"); // deliberate mismatch
    PubsubMessage message = new PubsubMessage(data, attributes);

    PCollection<PubsubMessage> input = pipeline.apply(Create.of(message));
    PCollection<LanguageBenchmarkJava.ValidatedMessage> validated =
        input.apply(ParDo.of(new LanguageBenchmarkJava.ValidateBenchmarkPayloadFn()));

    PAssert.that(validated).empty();
    pipeline.run();
  }
}
