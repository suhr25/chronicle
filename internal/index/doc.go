// Package index implements Chronicle's inverted index and compressed posting lists.
//
// Documents are identified by dense uint32 IDs. Label pairs and body tokens map
// to sorted, de-duplicated posting lists. Builders accumulate those lists in
// memory; the on-disk format stores symbol tables and delta-varint postings
// behind a magic header and a CRC32C footer so truncated or bit-flipped files
// are rejected as corrupt.
//
// Query helpers cover equality, inequality, and regular-expression label
// matchers together with token intersection for full-text filters.
package index
