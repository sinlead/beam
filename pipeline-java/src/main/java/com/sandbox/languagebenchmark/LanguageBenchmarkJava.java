package com.sandbox.languagebenchmark;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.runners.dataflow.DataflowRunner;
import org.apache.beam.runners.dataflow.DataflowPipelineJob;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;

/**
 * LANGUAGE_BENCHMARK stage, Java variant: the same linear Pub/Sub ->
 * Validate -> Encrypt (SHA-256) -> BigQuery pipeline as {@code
 * pipeline/throughput_benchmark.py} and {@code
 * pipeline/language_benchmark_python.py}, ported line-for-line to the Beam
 * Java SDK so the same fixed-size, fixed-count synthetic workload can be
 * compared across languages in {@code demo_language_benchmark_results}.
 *
 * <p>Message content is always synthetic filler bytes published by {@code
 * app/language_benchmark_publish_service.py}. Only the SHA-256 hash plus
 * small size/timing metadata ever reach BigQuery -- the raw bytes are
 * dropped inside {@link EncryptBenchmarkPayloadFn} and never written to any
 * sink.
 *
 * <p>Only ever invoked as a subprocess by {@code
 * app/language_benchmark_java_submission.py}, itself only reachable after
 * {@code shared.safety.assert_cloud_gates_open} has already passed on the
 * Python side. This class performs no gating of its own -- it trusts that
 * whoever invoked {@code mvn exec:java} with a real Pub/Sub subscription
 * and BigQuery table already did.
 */
public final class LanguageBenchmarkJava {

  private LanguageBenchmarkJava() {}

  static final String LANGUAGE = "JAVA";

  /** Must match pipeline.throughput_benchmark.SIZE_TIERS exactly. */
  static final Map<String, Integer> SIZE_TIERS = buildSizeTiers();

  private static Map<String, Integer> buildSizeTiers() {
    Map<String, Integer> tiers = new HashMap<>();
    tiers.put("1KB", 1_024);
    tiers.put("10KB", 10_240);
    tiers.put("20KB", 20_480);
    tiers.put("50KB", 51_200);
    tiers.put("100KB", 102_400);
    tiers.put("1MB", 1_048_576);
    tiers.put("2MB", 2_097_152);
    tiers.put("5MB", 5_242_880);
    tiers.put("10MB", 10_400_000);
    return tiers;
  }

  private static final String[] REQUIRED_ATTRIBUTES = {
    "run_id", "size_tier", "message_size_bytes", "message_index", "message_count", "published_at"
  };

  /** Carries a validated message's attributes + raw payload to the encrypt stage. */
  static final class ValidatedMessage implements Serializable {
    final Map<String, String> attributes;
    final byte[] data;

    ValidatedMessage(Map<String, String> attributes, byte[] data) {
      this.attributes = attributes;
      this.data = data;
    }
  }

  /**
   * VALIDATE stage. Mirrors pipeline.throughput_benchmark.
   * ValidateBenchmarkPayloadDoFn -- invalid messages are silently dropped
   * but counted, no tagged output, so the pipeline graph stays strictly
   * linear.
   */
  static final class ValidateBenchmarkPayloadFn extends DoFn<PubsubMessage, ValidatedMessage> {
    private final Counter validCounter =
        Metrics.counter("sandbox_beam_demo", "throughput_benchmark_messages_valid");
    private final Counter invalidCounter =
        Metrics.counter("sandbox_beam_demo", "throughput_benchmark_messages_invalid");

    @ProcessElement
    public void processElement(@Element PubsubMessage message, OutputReceiver<ValidatedMessage> out) {
      // PubsubMessage.getAttributeMap() returns a protobuf-backed
      // MapField view (org.apache.beam.vendor...MapField$MutabilityAwareMap),
      // not a plain java.util.Map -- it is NOT java.io.Serializable.
      // ValidatedMessage relies on the default SerializableCoder (Java
      // serialization), so storing that view directly fails on a real
      // Dataflow worker with NotSerializableException the moment the
      // element crosses a serialization boundary (confirmed against a
      // real streaming job; DirectRunner-based unit tests never hit this
      // path). Copying into a plain HashMap here is required, not
      // optional.
      Map<String, String> attributes =
          message.getAttributeMap() != null ? new HashMap<>(message.getAttributeMap()) : null;
      byte[] data = message.getPayload();
      if (attributes != null && isValid(data, attributes)) {
        validCounter.inc();
        out.output(new ValidatedMessage(attributes, data));
      } else {
        invalidCounter.inc();
      }
    }

    private boolean isValid(byte[] data, Map<String, String> attributes) {
      for (String field : REQUIRED_ATTRIBUTES) {
        String value = attributes.get(field);
        if (value == null || value.isEmpty()) {
          return false;
        }
      }
      String sizeTier = attributes.get("size_tier");
      if (!SIZE_TIERS.containsKey(sizeTier)) {
        return false;
      }
      int declaredSize;
      int messageIndex;
      int messageCount;
      try {
        declaredSize = Integer.parseInt(attributes.get("message_size_bytes"));
        messageIndex = Integer.parseInt(attributes.get("message_index"));
        messageCount = Integer.parseInt(attributes.get("message_count"));
      } catch (NumberFormatException e) {
        return false;
      }
      if (declaredSize != data.length) {
        return false;
      }
      return messageCount >= 1 && messageIndex >= 1 && messageIndex <= messageCount;
    }
  }

  /**
   * ENCRYPT stage. Mirrors pipeline.throughput_benchmark.
   * EncryptBenchmarkPayloadDoFn: computes {@code SHA256(hex(payload))} --
   * matching pipeline.pii_hash.hash_value(data.hex(), "sha256") exactly, so
   * a Python-published message hashed by this Java pipeline produces the
   * identical digest a Python worker would have produced for the same
   * bytes -- and drops the payload itself; only the hash and size/timing
   * metadata are ever emitted.
   */
  static final class EncryptBenchmarkPayloadFn extends DoFn<ValidatedMessage, TableRow> {
    private final Counter encryptedCounter =
        Metrics.counter("sandbox_beam_demo", "throughput_benchmark_messages_encrypted");

    @ProcessElement
    public void processElement(@Element ValidatedMessage message, OutputReceiver<TableRow> out) {
      Map<String, String> attributes = message.attributes;
      Instant publishedAt;
      try {
        publishedAt = Instant.parse(attributes.get("published_at"));
      } catch (Exception e) {
        publishedAt = Instant.now();
      }
      Instant processedAt = Instant.now();
      long latencyMs = Math.max(0, processedAt.toEpochMilli() - publishedAt.toEpochMilli());

      String digest = sha256HexOfHex(message.data);

      TableRow row = new TableRow();
      row.set("run_id", attributes.get("run_id"));
      row.set("language", LANGUAGE);
      row.set("size_tier", attributes.get("size_tier"));
      row.set("message_size_bytes", Long.parseLong(attributes.get("message_size_bytes")));
      row.set("message_index", Long.parseLong(attributes.get("message_index")));
      row.set("message_count", Long.parseLong(attributes.get("message_count")));
      row.set("hash_algorithm", "sha256");
      row.set("hash_value", digest);
      row.set("window_start", publishedAt.toString());
      row.set("window_end", processedAt.toString());
      row.set("end_to_end_latency_ms", latencyMs);
      // Structural guarantee, not a measurement: submission always sets
      // maxNumWorkers=1, which caps autoscaling at exactly one worker.
      row.set("worker_count", 1L);
      row.set("estimated_cost_usd", null);
      row.set("run_date", LocalDate.ofInstant(processedAt, ZoneOffset.UTC).toString());
      row.set("processed_at", processedAt.toString());

      encryptedCounter.inc();
      out.output(row);
    }

    private static String sha256HexOfHex(byte[] data) {
      String hex = toLowerHex(data);
      try {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] result = digest.digest(hex.getBytes(StandardCharsets.UTF_8));
        return toLowerHex(result);
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException("SHA-256 unavailable", e);
      }
    }

    private static String toLowerHex(byte[] bytes) {
      StringBuilder sb = new StringBuilder(bytes.length * 2);
      for (byte b : bytes) {
        sb.append(String.format("%02x", b));
      }
      return sb.toString();
    }
  }

  public static void main(String[] args) {
    LanguageBenchmarkOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(LanguageBenchmarkOptions.class);
    options.setRunner(DataflowRunner.class);
    options.as(StreamingOptions.class).setStreaming(true);

    Pipeline pipeline = Pipeline.create(options);

    PCollection<PubsubMessage> rawMessages =
        pipeline.apply(
            "ReadFromPubSub",
            PubsubIO.readMessagesWithAttributes().fromSubscription(options.getInputSubscription()));

    // Same one-shot AfterProcessingTime trigger pattern as
    // pipeline.main._apply_streaming_window: this sandbox publishes one
    // bounded synthetic batch per run, not a continuous stream.
    PCollection<PubsubMessage> windowed =
        rawMessages.apply(
            "StreamingWindow",
            Window.<PubsubMessage>into(new GlobalWindows())
                .triggering(AfterProcessingTime.pastFirstElementInPane().plusDelayOf(
                    org.joda.time.Duration.standardSeconds(20)))
                .discardingFiredPanes());

    PCollection<ValidatedMessage> validated =
        windowed.apply("ValidateBenchmarkPayload", ParDo.of(new ValidateBenchmarkPayloadFn()));
    PCollection<TableRow> encrypted =
        validated.apply("EncryptBenchmarkPayload", ParDo.of(new EncryptBenchmarkPayloadFn()));

    encrypted.apply(
        "WriteLanguageBenchmarkResultToBigQuery",
        BigQueryIO.writeTableRows()
            .to(options.getOutputTable())
            .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
            .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER));

    PipelineResult result = pipeline.run();
    if (result instanceof DataflowPipelineJob) {
      DataflowPipelineJob job = (DataflowPipelineJob) result;
      // Deliberately our own, explicitly-controlled sentinel line -- never
      // parse Beam's own log text for this, since its wording is not a
      // stable contract. See app/language_benchmark_java_submission.py.
      System.out.println("LANGUAGE_BENCHMARK_JOB_ID=" + job.getJobId());
      System.out.println("LANGUAGE_BENCHMARK_JOB_NAME=" + options.getJobName());
    }
  }
}
