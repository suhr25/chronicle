package otlp

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const defaultMaxBodyBytes = 4 << 20

func readRequestBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = defaultMaxBodyBytes
	}

	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	raw := http.MaxBytesReader(w, r.Body, maxBytes)

	var (
		reader io.Reader = raw
		closer io.Closer
	)
	switch encoding {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: gzip header: %w", ErrInvalidPayload, err)
		}
		closer = gz
		reader = gz
	case "zstd":
		dec, err := zstd.NewReader(raw, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(maxBytes)*2+1024))
		if err != nil {
			return nil, fmt.Errorf("%w: zstd header: %w", ErrInvalidPayload, err)
		}
		closer = dec.IOReadCloser()
		reader = dec
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedEncoding, encoding)
	}
	if closer != nil {
		defer func() { _ = closer.Close() }()
	}

	data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, ErrTooLarge
		}
		return nil, fmt.Errorf("%w: read body: %w", ErrInvalidPayload, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrTooLarge
	}
	return data, nil
}

func mediaType(contentType string) string {
	media, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(contentType)), ";")
	return strings.TrimSpace(media)
}
