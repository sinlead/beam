package com.sandbox.languagebenchmark;

import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;

/**
 * Pipeline options for the Java leg of the Language Benchmark tab.
 *
 * <p>Every value here is supplied on the command line by {@code
 * app/language_benchmark_java_submission.py} -- never hardcoded, and never
 * derived from anything other than server-side {@code Settings}.
 */
public interface LanguageBenchmarkOptions extends DataflowPipelineOptions {

  @Description("Pub/Sub subscription to read synthetic benchmark messages from")
  String getInputSubscription();

  void setInputSubscription(String value);

  @Description("Fully qualified BigQuery table (project:dataset.table) to write results to")
  String getOutputTable();

  void setOutputTable(String value);

  @Description("Hash algorithm label written to each row (fixed: sha256)")
  @Default.String("sha256")
  String getHashAlgorithm();

  void setHashAlgorithm(String value);
}
