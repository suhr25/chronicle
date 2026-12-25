// Package trace assembles stored spans into trace waterfalls and service
// dependency graphs.
//
// BuildWaterfall turns a slice of model.Span values into a deterministic
// parent-child tree ordered by start time. The assembler flags orphan spans,
// breaks parent-pointer cycles, computes per-span depth, start offset,
// duration, self-time, critical-path membership, error state, and clock-skew
// warnings, and exposes a pre-order Flatten for waterfall rendering.
//
// BuildServiceGraph infers caller-to-callee edges from parent-child spans and
// reports per-service and per-edge request counts, error rates, and latency
// percentiles. Service loads traces and time-range span scans from a
// storage.Engine and returns the same assembled views.
package trace
