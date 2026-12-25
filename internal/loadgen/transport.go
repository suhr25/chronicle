package loadgen

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/suhr25/chronicle/internal/model"
)

type exportResult struct {
	bytes   int64
	latency time.Duration
}

type exporter interface {
	exportLogs(ctx context.Context, logs []model.LogEntry) (exportResult, error)
	exportSpans(ctx context.Context, spans []model.Span) (exportResult, error)
	Close() error
}

func newExporter(cfg Config) (exporter, error) {
	switch cfg.Protocol {
	case ProtocolHTTP:
		return newHTTPExporter(cfg, "/v1/logs", "/v1/spans", "application/json", false), nil
	case ProtocolOTLPHTTP:
		return newHTTPExporter(cfg, "/v1/otlp/logs", "/v1/otlp/traces", "application/x-protobuf", true), nil
	case ProtocolOTLPGRPC:
		return newGRPCExporter(cfg)
	default:
		return nil, fmt.Errorf("%w: %q", ErrInvalidProtocol, cfg.Protocol)
	}
}

type httpExporter struct {
	client    *http.Client
	baseURL   string
	logsPath  string
	spansPath string
	content   string
	protobuf  bool
	gzip      bool
	okStatus  int
}

func newHTTPExporter(cfg Config, logsPath, spansPath, contentType string, protobuf bool) *httpExporter {
	ok := http.StatusAccepted
	if protobuf {
		ok = http.StatusOK
	}
	return &httpExporter{
		client: &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		baseURL:   cfg.TargetHTTP,
		logsPath:  logsPath,
		spansPath: spansPath,
		content:   contentType,
		protobuf:  protobuf,
		gzip:      cfg.Gzip,
		okStatus:  ok,
	}
}

func (e *httpExporter) exportLogs(ctx context.Context, logs []model.LogEntry) (exportResult, error) {
	var (
		payload []byte
		err     error
	)
	if e.protobuf {
		payload, err = proto.Marshal(encodeOTLPLogs(logs))
	} else {
		payload, err = encodeJSONLogs(logs)
	}
	if err != nil {
		return exportResult{}, err
	}
	return e.post(ctx, e.logsPath, payload)
}

func (e *httpExporter) exportSpans(ctx context.Context, spans []model.Span) (exportResult, error) {
	var (
		payload []byte
		err     error
	)
	if e.protobuf {
		payload, err = proto.Marshal(encodeOTLPSpans(spans))
	} else {
		payload, err = encodeJSONSpans(spans)
	}
	if err != nil {
		return exportResult{}, err
	}
	return e.post(ctx, e.spansPath, payload)
}

func (e *httpExporter) post(ctx context.Context, path string, payload []byte) (exportResult, error) {
	body := payload
	encoding := ""
	if e.gzip {
		compressed, err := gzipBytes(payload)
		if err != nil {
			return exportResult{}, err
		}
		body = compressed
		encoding = "gzip"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return exportResult{}, err
	}
	req.Header.Set("Content-Type", e.content)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}

	start := time.Now()
	resp, err := e.client.Do(req)
	latency := time.Since(start)
	result := exportResult{bytes: int64(len(body)), latency: latency}
	if err != nil {
		return result, fmt.Errorf("%w: %w", ErrExportFailed, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != e.okStatus {
		return result, fmt.Errorf("%w: %s status %d", ErrExportFailed, path, resp.StatusCode)
	}
	return result, nil
}

func (e *httpExporter) Close() error {
	e.client.CloseIdleConnections()
	return nil
}

type grpcExporter struct {
	conn   *grpc.ClientConn
	logs   collogspb.LogsServiceClient
	traces coltracepb.TraceServiceClient
}

func newGRPCExporter(cfg Config) (*grpcExporter, error) {
	conn, err := grpc.NewClient(cfg.TargetGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrExportFailed, err)
	}
	return &grpcExporter{
		conn:   conn,
		logs:   collogspb.NewLogsServiceClient(conn),
		traces: coltracepb.NewTraceServiceClient(conn),
	}, nil
}

func (e *grpcExporter) exportLogs(ctx context.Context, logs []model.LogEntry) (exportResult, error) {
	req := encodeOTLPLogs(logs)
	payload, err := proto.Marshal(req)
	if err != nil {
		return exportResult{}, err
	}
	start := time.Now()
	_, err = e.logs.Export(ctx, req)
	result := exportResult{bytes: int64(len(payload)), latency: time.Since(start)}
	if err != nil {
		return result, fmt.Errorf("%w: %w", ErrExportFailed, err)
	}
	return result, nil
}

func (e *grpcExporter) exportSpans(ctx context.Context, spans []model.Span) (exportResult, error) {
	req := encodeOTLPSpans(spans)
	payload, err := proto.Marshal(req)
	if err != nil {
		return exportResult{}, err
	}
	start := time.Now()
	_, err = e.traces.Export(ctx, req)
	result := exportResult{bytes: int64(len(payload)), latency: time.Since(start)}
	if err != nil {
		return result, fmt.Errorf("%w: %w", ErrExportFailed, err)
	}
	return result, nil
}

func (e *grpcExporter) Close() error {
	if e.conn == nil {
		return nil
	}
	return e.conn.Close()
}

func gzipBytes(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(src); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
