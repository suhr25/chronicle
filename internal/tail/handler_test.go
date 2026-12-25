package tail

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
)

func TestSSEStreamFilterHeartbeatAndDisconnect(t *testing.T) {
	t.Parallel()

	env := startTailEnv(t, ServerOptions{
		Heartbeat:     40 * time.Millisecond,
		StatsInterval: 40 * time.Millisecond,
	})

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, env.http.URL+"/v1/tail?target=logs&q="+`service=%22api%22`, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/tail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}
	if resp.Header.Get("Cache-Control") != "no-cache" {
		t.Fatalf("cache-control = %q", resp.Header.Get("Cache-Control"))
	}

	reader := bufio.NewReader(resp.Body)
	waitForSubscribers(t, env.broker, 1)

	submitLog(t, env.ingest, testLog("web", "skip-me", model.SeverityInfo))
	submitLog(t, env.ingest, testLog("api", "match-me", model.SeverityError))

	event, data := readSSE(t, reader, 2*time.Second)
	if event != "log" {
		t.Fatalf("event = %q data=%s", event, data)
	}
	var payload logJSON
	if err := json.Unmarshal([]byte(data), &payload); err != nil {
		t.Fatalf("decode log: %v", err)
	}
	if payload.Body != "match-me" || payload.Service != "api" || payload.Severity != "error" {
		t.Fatalf("payload = %+v", payload)
	}
	if payload.Labels["env"] != "prod" {
		t.Fatalf("labels = %+v", payload.Labels)
	}
	if _, err := time.Parse(time.RFC3339Nano, payload.Timestamp); err != nil {
		t.Fatalf("timestamp %q: %v", payload.Timestamp, err)
	}

	sawKeepalive := false
	sawStats := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (!sawKeepalive || !sawStats) {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read heartbeat: %v", err)
		}
		if strings.HasPrefix(line, ": keepalive") {
			sawKeepalive = true
		}
		if strings.HasPrefix(line, "event: stats") {
			sawStats = true
		}
	}
	if !sawKeepalive {
		t.Fatal("missing keepalive comment")
	}
	if !sawStats {
		t.Fatal("missing stats event")
	}

	_ = resp.Body.Close()
	waitForSubscribers(t, env.broker, 0)
}

func TestSSERejectsInvalidFilter(t *testing.T) {
	t.Parallel()

	env := startTailEnv(t, ServerOptions{})
	cases := []string{
		"/v1/tail?query=" + `logs%20%7C%20count%20by%20(service)`,
		"/v1/tail?query=service=",
		"/v1/tail?target=metrics",
		"/v1/tail?target=logs&query=" + `spans%20status=error`,
	}
	for _, path := range cases {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, env.http.URL+path, nil)
		if err != nil {
			t.Fatalf("request %s: %v", path, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s status = %d body=%s", path, resp.StatusCode, body)
		}
	}
}

func TestWebSocketStreamFilterUpdateAndClose(t *testing.T) {
	t.Parallel()

	env := startTailEnv(t, ServerOptions{
		Heartbeat:     50 * time.Millisecond,
		StatsInterval: time.Second,
	})

	conn := dialWS(t, env.http.URL, "/v1/tail/ws?target=all")
	defer conn.close()
	waitForSubscribers(t, env.broker, 1)

	submitLog(t, env.ingest, testLog("api", "first", model.SeverityInfo))
	msg := conn.readJSON(t)
	if msg.Type != "log" {
		t.Fatalf("first message = %+v", msg)
	}

	conn.writeJSON(t, map[string]string{"query": `service="web"`, "target": "logs"})
	ack := conn.readJSON(t)
	if ack.Type != "ack" || ack.Target != "logs" {
		t.Fatalf("ack = %+v", ack)
	}

	submitLog(t, env.ingest, testLog("api", "ignored", model.SeverityInfo))
	submitLog(t, env.ingest, testLog("web", "second", model.SeverityWarn))
	got := conn.readJSON(t)
	if got.Type != "log" {
		t.Fatalf("updated filter message = %+v", got)
	}
	var payload logJSON
	if err := json.Unmarshal(got.Data, &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload.Body != "second" {
		t.Fatalf("body = %q, want second", payload.Body)
	}

	conn.writeJSON(t, map[string]string{"query": `logs | count by (service)`})
	errMsg := conn.readJSON(t)
	if errMsg.Type != "error" || errMsg.Error == "" {
		t.Fatalf("error message = %+v", errMsg)
	}

	conn.close()
	waitForSubscribers(t, env.broker, 0)
}

func TestIngestToTailDelivery(t *testing.T) {
	t.Parallel()

	env := startTailEnv(t, ServerOptions{Heartbeat: time.Second, StatsInterval: time.Second})
	sub := mustSubscribe(t, env.broker, "", TargetAll)

	submitLog(t, env.ingest, testLog("checkout", "e2e-log", model.SeverityInfo))
	submitSpan(t, env.ingest, testSpan("checkout", "e2e-span", model.SpanStatusOk))

	events := drainEvents(t, sub, 2)
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Kind != KindLog || events[0].Log.Body != "e2e-log" {
		t.Fatalf("first event = %+v", events[0])
	}
	if events[1].Kind != KindSpan || events[1].Span.Name != "e2e-span" {
		t.Fatalf("second event = %+v", events[1])
	}
}

type tailEnv struct {
	broker *Broker
	ingest *ingest.Ingester
	http   *httptest.Server
}

func startTailEnv(t *testing.T, opts ServerOptions) tailEnv {
	t.Helper()
	broker := NewBroker(Options{BufferSize: 16})
	writer := &nopWriter{}
	ing, err := ingest.New(ingest.Config{FlushInterval: 5 * time.Millisecond}, writer)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.SetListener(broker)
	ing.Start()

	server := httptest.NewServer(NewServer(broker, opts).Handler())
	t.Cleanup(func() {
		server.Close()
		_ = ing.Close(context.Background())
		broker.Close()
	})
	return tailEnv{broker: broker, ingest: ing, http: server}
}

type nopWriter struct{}

func (nopWriter) AppendLogs(context.Context, []model.LogEntry) error { return nil }
func (nopWriter) AppendSpans(context.Context, []model.Span) error    { return nil }

func submitLog(t *testing.T, ing *ingest.Ingester, entry model.LogEntry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ing.SubmitLogs(ctx, []model.LogEntry{entry}, 64); err != nil {
		t.Fatalf("SubmitLogs: %v", err)
	}
}

func submitSpan(t *testing.T, ing *ingest.Ingester, span model.Span) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ing.SubmitSpans(ctx, []model.Span{span}, 64); err != nil {
		t.Fatalf("SubmitSpans: %v", err)
	}
}

func waitForSubscribers(t *testing.T, broker *Broker, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if broker.Stats().Subscribers == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("subscribers = %d, want %d", broker.Stats().Subscribers, want)
}

func readSSE(t *testing.T, reader *bufio.Reader, timeout time.Duration) (string, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var event, data string
	for time.Now().Before(deadline) {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read sse: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = strings.TrimPrefix(line, "data: ")
		case line == "":
			if event != "" && data != "" {
				return event, data
			}
			event, data = "", ""
		}
	}
	t.Fatal("timed out waiting for sse event")
	return "", ""
}

type wsClient struct {
	conn net.Conn
	rw   *bufio.ReadWriter
}

type wsClientMsg struct {
	Type   string          `json:"type"`
	Data   json.RawMessage `json:"data"`
	Query  string          `json:"query"`
	Target string          `json:"target"`
	Error  string          `json:"error"`
}

func dialWS(t *testing.T, base, path string) *wsClient {
	t.Helper()
	host := strings.TrimPrefix(base, "http://")
	conn, err := net.DialTimeout("tcp", host, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	keyBytes := make([]byte, 16)
	if _, err = rand.Read(keyBytes); err != nil {
		t.Fatalf("rand: %v", err)
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)
	req := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: %s\r\n\r\n", path, host, key)
	if _, err = conn.Write([]byte(req)); err != nil {
		t.Fatalf("handshake write: %v", err)
	}
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	status, err := rw.ReadString('\n')
	if err != nil {
		t.Fatalf("handshake status: %v", err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("handshake status = %q", status)
	}
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			t.Fatalf("handshake header: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	return &wsClient{conn: conn, rw: rw}
}

func (c *wsClient) close() {
	_ = c.conn.Close()
}

func (c *wsClient) writeJSON(t *testing.T, v any) {
	t.Helper()
	payload, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := c.writeFrame(0x1, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func (c *wsClient) readJSON(t *testing.T) wsClientMsg {
	t.Helper()
	timeout := 2 * time.Second
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
		opcode, payload, err := c.readFrame()
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		switch opcode {
		case 0x9:
			_ = c.writeFrame(0xa, payload)
			continue
		case 0xa:
			continue
		case 0x8:
			t.Fatal("websocket closed while waiting for JSON")
		case 0x1:
			var msg wsClientMsg
			if err := json.Unmarshal(payload, &msg); err != nil {
				t.Fatalf("decode ws json: %v (%s)", err, payload)
			}
			if msg.Type == "stats" {
				continue
			}
			return msg
		default:
			t.Fatalf("unexpected opcode %d", opcode)
		}
	}
	t.Fatal("timed out waiting for websocket message")
	return wsClientMsg{}
}

func (c *wsClient) writeFrame(opcode byte, payload []byte) error {
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	header := []byte{0x80 | opcode, 0x80 | byte(len(payload))}
	if len(payload) >= 126 {
		return fmt.Errorf("test payload too large")
	}
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	if _, err := c.rw.Write(header); err != nil {
		return err
	}
	if _, err := c.rw.Write(mask[:]); err != nil {
		return err
	}
	if _, err := c.rw.Write(masked); err != nil {
		return err
	}
	return c.rw.Flush()
}

func (c *wsClient) readFrame() (byte, []byte, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(c.rw, header); err != nil {
		return 0, nil, err
	}
	opcode := header[0] & 0x0f
	length := int(header[1] & 0x7f)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
			return 0, nil, err
		}
		length = int(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
			return 0, nil, err
		}
		length = int(binary.BigEndian.Uint64(ext[:]))
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.rw, payload); err != nil {
		return 0, nil, err
	}
	return opcode, payload, nil
}
