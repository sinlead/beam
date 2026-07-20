// Command languagebenchmark is the Go leg of the Language Benchmark tab:
// the same linear Pub/Sub -> Validate -> Encrypt (SHA-256) -> BigQuery
// pipeline as pipeline/throughput_benchmark.py and
// pipeline/language_benchmark_python.py, ported to the Beam Go SDK so the
// same fixed-size, fixed-count synthetic workload can be compared across
// languages in demo_language_benchmark_results.
//
// Message content is always synthetic filler bytes published by
// app/language_benchmark_publish_service.py. Only the SHA-256 hash plus
// small size/timing metadata ever reach BigQuery -- the raw bytes are
// dropped inside encryptFn and never written to any sink.
//
// Only ever invoked as a subprocess by
// app/language_benchmark_go_submission.py, itself only reachable after
// shared.safety.assert_cloud_gates_open has already passed on the Python
// side. This program performs no gating of its own.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"reflect"
	"strconv"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window/trigger"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/io/bigqueryio"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/io/pubsubio"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/log"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/options/gcpopts"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/x/beamx"
	pb "google.golang.org/genproto/googleapis/pubsub/v1"

	// Side-effect import: registers the "dataflow"/"DataflowRunner" runner.
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/dataflow"
)

const benchmarkLanguage = "GO"

// Must match pipeline.throughput_benchmark.SIZE_TIERS exactly.
var sizeTiers = map[string]int64{
	"1KB":   1_024,
	"10KB":  10_240,
	"20KB":  20_480,
	"50KB":  51_200,
	"100KB": 102_400,
	"1MB":   1_048_576,
	"2MB":   2_097_152,
	"5MB":   5_242_880,
	"10MB":  10_400_000,
}

var (
	inputSubscription = flag.String("input_subscription", "", "Pub/Sub subscription (bare name, not full path) to read benchmark messages from")
	outputTable       = flag.String("output_table", "", "Fully qualified BigQuery table (project:dataset.table) to write results to")
)

// ValidatedMessage carries a validated message's parsed attributes + raw
// payload to the encrypt stage. Flat, primitive fields only (no map) to
// keep this a plain, reliably-coded Beam schema type.
type ValidatedMessage struct {
	RunID            string
	SizeTier         string
	MessageSizeBytes int64
	MessageIndex     int64
	MessageCount     int64
	PublishedAt      string
	Data             []byte
}

// BenchmarkRow is the final row shape written to
// demo_language_benchmark_results -- field names/tags match the BigQuery
// schema in infra/bigquery_schema.sql exactly.
type BenchmarkRow struct {
	RunID             string `bigquery:"run_id"`
	Language          string `bigquery:"language"`
	SizeTier          string `bigquery:"size_tier"`
	MessageSizeBytes  int64  `bigquery:"message_size_bytes"`
	MessageIndex      int64  `bigquery:"message_index"`
	MessageCount      int64  `bigquery:"message_count"`
	HashAlgorithm     string `bigquery:"hash_algorithm"`
	HashValue         string `bigquery:"hash_value"`
	WindowStart       string `bigquery:"window_start"`
	WindowEnd         string `bigquery:"window_end"`
	EndToEndLatencyMs int64  `bigquery:"end_to_end_latency_ms"`
	WorkerCount       int64  `bigquery:"worker_count"`
	// bigquery.InferSchema only recognizes its own Null* wrapper types for
	// nullable fields -- a plain *float64 panics at schema-inference time
	// ("type *float64 is not supported"), confirmed against a real
	// submission. The zero value (Valid: false) is exactly NULL, which is
	// all this pipeline ever writes here (see EncryptFn).
	EstimatedCostUsd bigquery.NullFloat64 `bigquery:"estimated_cost_usd"`
	RunDate          string               `bigquery:"run_date"`
	ProcessedAt      string               `bigquery:"processed_at"`
}

var (
	validCounter     = beam.NewCounter("sandbox_beam_demo", "throughput_benchmark_messages_valid")
	invalidCounter   = beam.NewCounter("sandbox_beam_demo", "throughput_benchmark_messages_invalid")
	encryptedCounter = beam.NewCounter("sandbox_beam_demo", "throughput_benchmark_messages_encrypted")
)

func init() {
	beam.RegisterType(reflect.TypeOf((*ValidatedMessage)(nil)).Elem())
	beam.RegisterType(reflect.TypeOf((*BenchmarkRow)(nil)).Elem())
	beam.RegisterFunction(validateFn)
	beam.RegisterFunction(encryptFn)
}

// requiredAttributes mirrors pipeline.throughput_benchmark._REQUIRED_ATTRIBUTES.
var requiredAttributes = []string{
	"run_id", "size_tier", "message_size_bytes", "message_index", "message_count", "published_at",
}

// validateFn mirrors pipeline.throughput_benchmark.ValidateBenchmarkPayloadDoFn:
// invalid messages are silently dropped but counted, no tagged output, so
// the pipeline graph stays strictly linear.
func validateFn(ctx context.Context, msg *pb.PubsubMessage, emit func(ValidatedMessage)) {
	attrs := msg.GetAttributes()
	data := msg.GetData()

	for _, key := range requiredAttributes {
		if attrs[key] == "" {
			invalidCounter.Inc(ctx, 1)
			return
		}
	}

	tierSize, tierOk := sizeTiers[attrs["size_tier"]]
	declaredSize, err1 := strconv.ParseInt(attrs["message_size_bytes"], 10, 64)
	msgIndex, err2 := strconv.ParseInt(attrs["message_index"], 10, 64)
	msgCount, err3 := strconv.ParseInt(attrs["message_count"], 10, 64)
	_ = tierSize
	if !tierOk || err1 != nil || err2 != nil || err3 != nil {
		invalidCounter.Inc(ctx, 1)
		return
	}
	if declaredSize != int64(len(data)) {
		invalidCounter.Inc(ctx, 1)
		return
	}
	if msgCount < 1 || msgIndex < 1 || msgIndex > msgCount {
		invalidCounter.Inc(ctx, 1)
		return
	}

	validCounter.Inc(ctx, 1)
	emit(ValidatedMessage{
		RunID:            attrs["run_id"],
		SizeTier:         attrs["size_tier"],
		MessageSizeBytes: declaredSize,
		MessageIndex:     msgIndex,
		MessageCount:     msgCount,
		PublishedAt:      attrs["published_at"],
		Data:             data,
	})
}

// encryptFn mirrors pipeline.throughput_benchmark.EncryptBenchmarkPayloadDoFn:
// computes SHA256(hex(payload)) -- matching pipeline.pii_hash.hash_value
// (data.hex(), "sha256") exactly -- and drops the payload itself; only the
// hash and size/timing metadata are ever emitted.
func encryptFn(ctx context.Context, msg ValidatedMessage, emit func(BenchmarkRow)) {
	publishedAt, err := time.Parse(time.RFC3339Nano, msg.PublishedAt)
	if err != nil {
		publishedAt = time.Now().UTC()
	}
	processedAt := time.Now().UTC()
	latencyMs := processedAt.Sub(publishedAt).Milliseconds()
	if latencyMs < 0 {
		latencyMs = 0
	}

	hexPayload := hex.EncodeToString(msg.Data)
	sum := sha256.Sum256([]byte(hexPayload))
	digest := hex.EncodeToString(sum[:])

	row := BenchmarkRow{
		RunID:             msg.RunID,
		Language:          benchmarkLanguage,
		SizeTier:          msg.SizeTier,
		MessageSizeBytes:  msg.MessageSizeBytes,
		MessageIndex:      msg.MessageIndex,
		MessageCount:      msg.MessageCount,
		HashAlgorithm:     "sha256",
		HashValue:         digest,
		WindowStart:       publishedAt.Format(time.RFC3339Nano),
		WindowEnd:         processedAt.Format(time.RFC3339Nano),
		EndToEndLatencyMs: latencyMs,
		// Structural guarantee, not a measurement: submission always sets
		// max_num_workers=1, which caps autoscaling at exactly one worker.
		WorkerCount: 1,
		// Zero value (Valid: false) -- always NULL, never a fabricated cost.
		EstimatedCostUsd: bigquery.NullFloat64{},
		RunDate:          processedAt.Format("2006-01-02"),
		ProcessedAt:      processedAt.Format(time.RFC3339Nano),
	}
	encryptedCounter.Inc(ctx, 1)
	emit(row)
}

func main() {
	flag.Parse()
	beam.Init()

	ctx := context.Background()
	if *inputSubscription == "" {
		log.Exit(ctx, "missing required flag: --input_subscription")
	}
	if *outputTable == "" {
		log.Exit(ctx, "missing required flag: --output_table")
	}
	if *gcpopts.Project == "" {
		log.Exit(ctx, "missing required flag: --project")
	}

	p := beam.NewPipeline()
	s := p.Root()

	raw := pubsubio.Read(s, *gcpopts.Project, pubsubio.ReadOptions{
		Subscription:   *inputSubscription,
		WithAttributes: true,
	})

	// Same one-shot AfterProcessingTime trigger pattern as
	// pipeline.main._apply_streaming_window / LanguageBenchmarkJava: this
	// sandbox publishes one bounded synthetic batch per run, not a
	// continuous stream.
	windowed := beam.WindowInto(s, window.NewGlobalWindows(), raw,
		beam.Trigger(trigger.AfterProcessingTime().PlusDelay(20*time.Second)),
		beam.PanesAccumulate())

	validated := beam.ParDo(s, validateFn, windowed)
	rows := beam.ParDo(s, encryptFn, validated)

	bigqueryio.Write(s, *gcpopts.Project, *outputTable, rows,
		bigqueryio.WithCreateDisposition(bigquery.CreateNever))

	result, err := beamx.RunWithMetrics(ctx, p)
	if err != nil {
		log.Exitf(ctx, "Failed to execute job: %v", err)
	}
	// Deliberately our own, explicitly-controlled sentinel line -- never
	// parse the SDK's own log text for this. See
	// app/language_benchmark_go_submission.py.
	fmt.Println("LANGUAGE_BENCHMARK_JOB_ID=" + result.JobID())
}
