package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	pb "google.golang.org/genproto/googleapis/pubsub/v1"
)

// Direct function-call tests (no Beam pipeline needed): validateFn/encryptFn
// are plain functions taking an emit callback, so they can be exercised the
// same way any Go function under test would be. Mirrors the coverage in
// tests/test_throughput_benchmark_pipeline.py and
// pipeline-java/.../LanguageBenchmarkJavaTest.java.

func validAttributes() map[string]string {
	return map[string]string{
		"run_id":             "run-language-benchmark-test",
		"size_tier":          "10KB",
		"message_size_bytes": "10240",
		"message_index":      "1",
		"message_count":      "1",
		"published_at":       time.Now().UTC().Format(time.RFC3339Nano),
	}
}

func payloadOfSize(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i % 256)
	}
	return data
}

func expectedHash(data []byte) string {
	hexPayload := hex.EncodeToString(data)
	sum := sha256.Sum256([]byte(hexPayload))
	return hex.EncodeToString(sum[:])
}

func TestValidateFnAcceptsWellFormedMessage(t *testing.T) {
	data := payloadOfSize(10_240)
	msg := &pb.PubsubMessage{Data: data, Attributes: validAttributes()}

	var got []ValidatedMessage
	validateFn(context.Background(), msg, func(v ValidatedMessage) { got = append(got, v) })

	if len(got) != 1 {
		t.Fatalf("expected 1 validated message, got %d", len(got))
	}
	if got[0].RunID != "run-language-benchmark-test" {
		t.Errorf("unexpected run_id: %v", got[0].RunID)
	}
	if got[0].SizeTier != "10KB" {
		t.Errorf("unexpected size_tier: %v", got[0].SizeTier)
	}
}

func TestValidateFnDropsMessageOnSizeMismatch(t *testing.T) {
	attrs := validAttributes()
	attrs["message_size_bytes"] = "999" // deliberate mismatch
	data := payloadOfSize(10_240)
	msg := &pb.PubsubMessage{Data: data, Attributes: attrs}

	var got []ValidatedMessage
	validateFn(context.Background(), msg, func(v ValidatedMessage) { got = append(got, v) })

	if len(got) != 0 {
		t.Fatalf("expected message to be dropped, got %d", len(got))
	}
}

func TestValidateFnDropsMessageOnUnknownSizeTier(t *testing.T) {
	attrs := validAttributes()
	attrs["size_tier"] = "1GB"
	data := payloadOfSize(10_240)
	msg := &pb.PubsubMessage{Data: data, Attributes: attrs}

	var got []ValidatedMessage
	validateFn(context.Background(), msg, func(v ValidatedMessage) { got = append(got, v) })

	if len(got) != 0 {
		t.Fatalf("expected message to be dropped, got %d", len(got))
	}
}

func TestEncryptFnProducesRowWithLanguageTagAndNoRawPayload(t *testing.T) {
	data := payloadOfSize(10_240)
	want := expectedHash(data)
	input := ValidatedMessage{
		RunID:            "run-language-benchmark-test",
		SizeTier:         "10KB",
		MessageSizeBytes: 10_240,
		MessageIndex:     1,
		MessageCount:     1,
		PublishedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		Data:             data,
	}

	var got []BenchmarkRow
	encryptFn(context.Background(), input, func(r BenchmarkRow) { got = append(got, r) })

	if len(got) != 1 {
		t.Fatalf("expected 1 row, got %d", len(got))
	}
	row := got[0]
	if row.Language != "GO" {
		t.Errorf("expected language GO, got %v", row.Language)
	}
	if row.HashValue != want {
		t.Errorf("hash mismatch: got %v want %v", row.HashValue, want)
	}
	if row.WorkerCount != 1 {
		t.Errorf("expected worker_count 1, got %v", row.WorkerCount)
	}
	if row.EstimatedCostUsd.Valid {
		t.Errorf("expected estimated_cost_usd NULL (Valid=false), got %v", row.EstimatedCostUsd.Float64)
	}
	if row.EndToEndLatencyMs < 0 {
		t.Errorf("expected non-negative latency, got %v", row.EndToEndLatencyMs)
	}
}
