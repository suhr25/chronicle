package tail

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/suhr25/chronicle/internal/cql"
)

const (
	wsGUID           = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	wsMaxPayload     = 1 << 20
	wsOpcodeContinue = 0x0
	wsOpcodeText     = 0x1
	wsOpcodeBinary   = 0x2
	wsOpcodeClose    = 0x8
	wsOpcodePing     = 0x9
	wsOpcodePong     = 0xa
	wsCloseNormal    = 1000
	wsCloseGoingAway = 1001
	wsCloseProtocol  = 1002
	wsCloseTooBig    = 1009
)

type wsConn struct {
	conn net.Conn
	rw   *bufio.ReadWriter
	mu   sync.Mutex
}

type wsControl struct {
	Query  string `json:"query"`
	Q      string `json:"q"`
	Target string `json:"target"`
}

type wsEnvelope struct {
	Type   string `json:"type"`
	Data   any    `json:"data,omitempty"`
	Query  string `json:"query,omitempty"`
	Target string `json:"target,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	if !isWebSocketUpgrade(r) {
		writeError(w, http.StatusBadRequest, "websocket upgrade required")
		return
	}
	sub, ok := s.subscribeRequest(w, r)
	if !ok {
		return
	}
	defer s.broker.Unsubscribe(sub)

	conn, err := upgradeWebSocket(w, r)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()

	ctx := r.Context()
	readErr := make(chan error, 1)
	control := make(chan wsControl, 4)
	go func() {
		readErr <- conn.readLoop(control)
	}()

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	statsTick := time.NewTicker(s.statsInterval)
	defer statsTick.Stop()

	lastDropped := sub.Dropped()
	closeCode := wsCloseNormal
	defer func() {
		_ = conn.writeClose(closeCode, "")
	}()

	for {
		select {
		case <-ctx.Done():
			closeCode = wsCloseGoingAway
			return
		case err := <-readErr:
			if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				closeCode = wsCloseProtocol
			}
			return
		case msg := <-control:
			if err := s.applyWSControl(conn, sub, msg); err != nil {
				return
			}
		case event, open := <-sub.C():
			if !open {
				closeCode = wsCloseGoingAway
				return
			}
			if err := conn.writeJSON(wsEnvelope{Type: string(event.Kind), Data: encodeEventData(event)}); err != nil {
				return
			}
			if dropped := sub.Dropped(); dropped > lastDropped {
				if err := conn.writeJSON(statsEnvelope(s.broker.Stats(), dropped)); err != nil {
					return
				}
				lastDropped = dropped
			}
		case <-heartbeat.C:
			if err := conn.writePing(); err != nil {
				return
			}
		case <-statsTick.C:
			dropped := sub.Dropped()
			if err := conn.writeJSON(statsEnvelope(s.broker.Stats(), dropped)); err != nil {
				return
			}
			lastDropped = dropped
		}
	}
}

func (s *Server) applyWSControl(conn *wsConn, sub *Subscriber, msg wsControl) error {
	query := firstNonEmpty(msg.Query, msg.Q)
	targetRaw := msg.Target
	if strings.TrimSpace(targetRaw) == "" {
		targetRaw = string(sub.Filter().Target)
	}
	target, err := ParseTarget(targetRaw)
	if err != nil {
		return conn.writeJSON(wsEnvelope{Type: "error", Error: err.Error()})
	}
	filter, err := CompileFilter(query, target)
	if err != nil {
		return conn.writeJSON(wsEnvelope{Type: "error", Error: filterErrorMessage(err)})
	}
	sub.SetFilter(filter)
	return conn.writeJSON(wsEnvelope{
		Type:   "ack",
		Query:  filter.Query,
		Target: string(filter.Target),
	})
}

func statsEnvelope(stats Stats, subDropped uint64) wsEnvelope {
	return wsEnvelope{
		Type: "stats",
		Data: subscriberStatsJSON{
			Subscribers: stats.Subscribers,
			Published:   stats.Published,
			Delivered:   stats.Delivered,
			Dropped:     stats.Dropped,
			SubDropped:  subDropped,
		},
	}
}

func filterErrorMessage(err error) string {
	var pe *cql.ParseError
	if errors.As(err, &pe) && pe != nil {
		return pe.Message
	}
	return err.Error()
}

func isWebSocketUpgrade(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	if !headerContainsToken(r.Header.Get("Connection"), "upgrade") {
		return false
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		return false
	}
	return r.Header.Get("Sec-WebSocket-Key") != ""
}

func headerContainsToken(header, token string) bool {
	for _, part := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(part), token) {
			return true
		}
	}
	return false
}

func upgradeWebSocket(w http.ResponseWriter, r *http.Request) (*wsConn, error) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		writeError(w, http.StatusInternalServerError, "websocket hijack is unsupported")
		return nil, errors.New("hijack unsupported")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}
	accept := websocketAccept(r.Header.Get("Sec-WebSocket-Key"))
	_, err = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return &wsConn{conn: conn, rw: rw}, nil
}

func websocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func (c *wsConn) Close() error {
	return c.conn.Close()
}

func (c *wsConn) readLoop(control chan<- wsControl) error {
	for {
		opcode, payload, err := c.readMessage()
		if err != nil {
			return err
		}
		switch opcode {
		case wsOpcodeClose:
			return io.EOF
		case wsOpcodeText:
			if !utf8.Valid(payload) {
				return errors.New("invalid websocket text")
			}
			if err := c.dispatchText(control, payload); err != nil {
				return err
			}
		case wsOpcodeBinary:
			return errors.New("binary websocket frames are unsupported")
		default:
			return fmt.Errorf("unsupported websocket opcode %d", opcode)
		}
	}
}

func (c *wsConn) dispatchText(control chan<- wsControl, payload []byte) error {
	var msg wsControl
	if err := json.Unmarshal(payload, &msg); err != nil {
		return c.writeJSON(wsEnvelope{Type: "error", Error: "invalid control message"})
	}
	select {
	case control <- msg:
		return nil
	default:
		return c.writeJSON(wsEnvelope{Type: "error", Error: "control queue is full"})
	}
}

func (c *wsConn) readMessage() (byte, []byte, error) {
	var (
		msgOp   byte
		payload []byte
	)
	for {
		fin, opcode, frame, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch opcode {
		case wsOpcodePing:
			if err := c.writeFrame(wsOpcodePong, frame); err != nil {
				return 0, nil, err
			}
			continue
		case wsOpcodePong:
			continue
		case wsOpcodeClose:
			return opcode, frame, nil
		case wsOpcodeContinue:
			if msgOp == 0 {
				return 0, nil, errors.New("unexpected websocket continuation")
			}
			payload = append(payload, frame...)
		case wsOpcodeText, wsOpcodeBinary:
			if msgOp != 0 {
				return 0, nil, errors.New("unexpected websocket data frame")
			}
			msgOp = opcode
			payload = append(payload[:0], frame...)
		default:
			return 0, nil, fmt.Errorf("unsupported websocket opcode %d", opcode)
		}
		if len(payload) > wsMaxPayload {
			_ = c.writeClose(wsCloseTooBig, "payload too large")
			return 0, nil, errors.New("websocket payload too large")
		}
		if fin {
			if msgOp == 0 {
				return 0, nil, errors.New("unexpected websocket continuation")
			}
			return msgOp, payload, nil
		}
	}
}

func (c *wsConn) readFrame() (bool, byte, []byte, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(c.rw, header); err != nil {
		return false, 0, nil, err
	}
	fin := header[0]&0x80 != 0
	if header[0]&0x70 != 0 {
		return false, 0, nil, errors.New("websocket reserved bits are set")
	}
	opcode := header[0] & 0x0f
	masked := header[1]&0x80 != 0
	if !masked {
		return false, 0, nil, errors.New("client websocket frames must be masked")
	}
	length := int(header[1] & 0x7f)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = int(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
			return false, 0, nil, err
		}
		n := binary.BigEndian.Uint64(ext[:])
		if n > uint64(wsMaxPayload) {
			return false, 0, nil, errors.New("websocket payload too large")
		}
		length = int(n)
	}
	if opcode >= 0x8 && (!fin || length > 125) {
		return false, 0, nil, errors.New("invalid websocket control frame")
	}
	if length > wsMaxPayload {
		return false, 0, nil, errors.New("websocket payload too large")
	}
	var mask [4]byte
	if _, err := io.ReadFull(c.rw, mask[:]); err != nil {
		return false, 0, nil, err
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.rw, payload); err != nil {
		return false, 0, nil, err
	}
	for i := range payload {
		payload[i] ^= mask[i%4]
	}
	return fin, opcode, payload, nil
}

func (c *wsConn) writeJSON(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.writeFrame(wsOpcodeText, payload)
}

func (c *wsConn) writePing() error {
	return c.writeFrame(wsOpcodePing, nil)
}

func (c *wsConn) writeClose(code int, reason string) error {
	payload := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(payload[:2], uint16(code))
	copy(payload[2:], reason)
	return c.writeFrame(wsOpcodeClose, payload)
}

func (c *wsConn) writeFrame(opcode byte, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	header := []byte{0x80 | opcode}
	n := len(payload)
	switch {
	case n < 126:
		header = append(header, byte(n))
	case n <= 0xffff:
		header = append(header, 126, byte(n>>8), byte(n))
	default:
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		header = append(header, 127)
		header = append(header, ext[:]...)
	}
	if _, err := c.rw.Write(header); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.rw.Write(payload); err != nil {
			return err
		}
	}
	return c.rw.Flush()
}
