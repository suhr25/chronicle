package api

import (
	"net/http"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func (s *Server) handleTrace(w http.ResponseWriter, r *http.Request) {
	rawID := r.PathValue("trace_id")
	id, err := model.ParseTraceID(rawID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid trace id")
		return
	}
	if s == nil || s.traces == nil {
		writeError(w, http.StatusServiceUnavailable, "trace service is unavailable")
		return
	}
	wf, err := s.traces.GetTrace(r.Context(), id)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, encodeWaterfall(wf))
}

func (s *Server) handleServices(w http.ResponseWriter, r *http.Request) {
	start, end, err := requestWindow(r, s)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s == nil || s.traces == nil {
		writeError(w, http.StatusServiceUnavailable, "trace service is unavailable")
		return
	}
	nodes, err := s.traces.ListServices(r.Context(), start, end)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, servicesResponse{Services: encodeServices(nodes)})
}

func (s *Server) handleServiceGraph(w http.ResponseWriter, r *http.Request) {
	start, end, err := requestWindow(r, s)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s == nil || s.traces == nil {
		writeError(w, http.StatusServiceUnavailable, "trace service is unavailable")
		return
	}
	graph, err := s.traces.GetServiceGraph(r.Context(), start, end)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, encodeGraph(graph))
}

func requestWindow(r *http.Request, s *Server) (time.Time, time.Time, error) {
	now := time.Now()
	if s != nil && s.now != nil {
		now = s.now()
	}
	values := r.URL.Query()
	return resolveWindow(values.Get("start"), values.Get("end"), now)
}
