package tail

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
)

const (
	defaultHeartbeat     = 15 * time.Second
	defaultStatsInterval = 15 * time.Second
)

// Server serves live-tail SSE and WebSocket endpoints.
type Server struct {
	broker        *Broker
	heartbeat     time.Duration
	statsInterval time.Duration
}

// ServerOptions configures streaming intervals.
type ServerOptions struct {
	Heartbeat     time.Duration
	StatsInterval time.Duration
}

// NewServer constructs a tail HTTP server backed by broker.
func NewServer(broker *Broker, opts ServerOptions) *Server {
	heartbeat := opts.Heartbeat
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}
	statsInterval := opts.StatsInterval
	if statsInterval <= 0 {
		statsInterval = heartbeat
	}
	return &Server{
		broker:        broker,
		heartbeat:     heartbeat,
		statsInterval: statsInterval,
	}
}

// Handler returns an HTTP handler for the tail routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.Register(mux)
	return mux
}

// Register mounts GET /v1/tail and GET /v1/tail/ws on mux.
func (s *Server) Register(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("GET /v1/tail", s.handleSSE)
	mux.HandleFunc("GET /v1/tail/ws", s.handleWS)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	sub, ok := s.subscribeRequest(w, r)
	if !ok {
		return
	}
	defer s.broker.Unsubscribe(sub)

	clearStreamDeadlines(w)
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming is unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	statsTick := time.NewTicker(s.statsInterval)
	defer statsTick.Stop()

	lastDropped := sub.Dropped()
	for {
		select {
		case <-r.Context().Done():
			return
		case event, open := <-sub.C():
			if !open {
				return
			}
			if err := writeSSEEvent(w, event); err != nil {
				return
			}
			if dropped := sub.Dropped(); dropped > lastDropped {
				if err := writeSSEStats(w, s.broker.Stats(), dropped); err != nil {
					return
				}
				lastDropped = dropped
			}
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := w.Write([]byte(": keepalive\n\n")); err != nil {
				return
			}
			flusher.Flush()
		case <-statsTick.C:
			dropped := sub.Dropped()
			if err := writeSSEStats(w, s.broker.Stats(), dropped); err != nil {
				return
			}
			lastDropped = dropped
			flusher.Flush()
		}
	}
}

func (s *Server) subscribeRequest(w http.ResponseWriter, r *http.Request) (*Subscriber, bool) {
	if s == nil || s.broker == nil {
		writeError(w, http.StatusServiceUnavailable, "tail broker is unavailable")
		return nil, false
	}
	filter, err := filterFromRequest(r)
	if err != nil {
		writeFilterError(w, err)
		return nil, false
	}
	sub, err := s.broker.Subscribe(filter)
	if err != nil {
		if errors.Is(err, ErrClosed) {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return nil, false
		}
		writeError(w, http.StatusInternalServerError, "subscribe failed")
		return nil, false
	}
	return sub, true
}

func filterFromRequest(r *http.Request) (Filter, error) {
	values := r.URL.Query()
	target, err := ParseTarget(values.Get("target"))
	if err != nil {
		return Filter{}, err
	}
	query := firstNonEmpty(values.Get("query"), values.Get("q"))
	return CompileFilter(query, target)
}

func writeSSEEvent(w http.ResponseWriter, event Event) error {
	payload, err := json.Marshal(encodeEventData(event))
	if err != nil {
		return err
	}
	_, err = w.Write([]byte("event: " + string(event.Kind) + "\ndata: " + string(payload) + "\n\n"))
	return err
}

func writeSSEStats(w http.ResponseWriter, stats Stats, subDropped uint64) error {
	payload, err := json.Marshal(subscriberStatsJSON{
		Subscribers: stats.Subscribers,
		Published:   stats.Published,
		Delivered:   stats.Delivered,
		Dropped:     stats.Dropped,
		SubDropped:  subDropped,
	})
	if err != nil {
		return err
	}
	_, err = w.Write([]byte("event: stats\ndata: " + string(payload) + "\n\n"))
	return err
}

func clearStreamDeadlines(w http.ResponseWriter) {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, message string) {
	if message == "" {
		message = http.StatusText(status)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorResponse{Error: message, Message: message})
}

func writeFilterError(w http.ResponseWriter, err error) {
	var pe *cql.ParseError
	if errors.As(err, &pe) && pe != nil {
		writeError(w, http.StatusBadRequest, pe.Message)
		return
	}
	writeError(w, http.StatusBadRequest, err.Error())
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
