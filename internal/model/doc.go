// Package model defines Chronicle's log and distributed-trace data types.
//
// The types in this package are the in-memory representation used by ingest,
// storage, and query. Identifiers, labels, and enumerations are canonicalized
// so that fingerprints and binary encodings stay stable across process
// restarts and replica boundaries.
package model
