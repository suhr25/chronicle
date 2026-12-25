package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/query"
)

type queryInput struct {
	Query  string
	Target string
	Start  json.RawMessage
	End    json.RawMessage
	Limit  int
	Cursor string
}

type queryBody struct {
	Query  string          `json:"query"`
	Q      string          `json:"q"`
	Target string          `json:"target"`
	Start  json.RawMessage `json:"start"`
	End    json.RawMessage `json:"end"`
	Limit  *int            `json:"limit"`
	Cursor string          `json:"cursor"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	input, err := parseQueryInput(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(input.Query) == "" {
		writeError(w, http.StatusBadRequest, "query is required")
		return
	}

	target, err := parseTarget(input.Target)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	now := time.Now()
	if s != nil && s.now != nil {
		now = s.now()
	}
	start, end, err := resolveWindowJSON(input.Start, input.End, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	limit := input.Limit
	if limit == 0 {
		limit = defaultPageLimit
	}
	if limit < 0 {
		writeError(w, http.StatusBadRequest, "limit must be positive")
		return
	}
	if limit > maxPageLimit {
		limit = maxPageLimit
	}

	startNano := start.UnixNano()
	endNano := end.UnixNano()
	hash := queryHash(input.Query, target.String())
	cur, err := decodeCursor(input.Cursor, hash)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	offset := cur.Offset
	if input.Cursor != "" {
		startNano = cur.Start
		endNano = cur.End
	}

	if s == nil || s.query == nil {
		writeError(w, http.StatusServiceUnavailable, "query engine is unavailable")
		return
	}

	result, err := s.query.Execute(r.Context(), query.Request{
		Query:  input.Query,
		Start:  startNano,
		End:    endNano,
		Target: target,
		Limit:  query.MaxResultLimit,
	})
	if err != nil {
		writeQueryError(w, err)
		return
	}

	resp, err := paginateResult(result, offset, limit, hash, startNano, endNano)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func parseQueryInput(r *http.Request) (queryInput, error) {
	values := r.URL.Query()
	input := queryInput{
		Query:  firstNonEmpty(values.Get("query"), values.Get("q")),
		Target: values.Get("target"),
		Start:  rawString(values.Get("start")),
		End:    rawString(values.Get("end")),
		Cursor: values.Get("cursor"),
	}
	if rawLimit := strings.TrimSpace(values.Get("limit")); rawLimit != "" {
		limit, err := strconv.Atoi(rawLimit)
		if err != nil {
			return queryInput{}, fmt.Errorf("invalid limit")
		}
		input.Limit = limit
	}

	if r.Method != http.MethodPost {
		return input, nil
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxQueryBytes+1))
	if err != nil {
		return queryInput{}, fmt.Errorf("invalid request body")
	}
	if len(body) > maxQueryBytes {
		return queryInput{}, fmt.Errorf("request body too large")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return input, nil
	}

	var payload queryBody
	if err := json.Unmarshal(body, &payload); err != nil {
		return queryInput{}, fmt.Errorf("invalid JSON body")
	}
	if q := firstNonEmpty(payload.Query, payload.Q); q != "" {
		input.Query = q
	}
	if payload.Target != "" {
		input.Target = payload.Target
	}
	if len(payload.Start) > 0 {
		input.Start = payload.Start
	}
	if len(payload.End) > 0 {
		input.End = payload.End
	}
	if payload.Limit != nil {
		input.Limit = *payload.Limit
	}
	if payload.Cursor != "" {
		input.Cursor = payload.Cursor
	}
	return input, nil
}

func parseTarget(raw string) (cql.Target, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return cql.TargetAuto, nil
	case "logs":
		return cql.TargetLogs, nil
	case "spans":
		return cql.TargetSpans, nil
	default:
		return cql.TargetAuto, fmt.Errorf("invalid target %q", raw)
	}
}

func paginateResult(result *query.Result, offset, limit int, hash string, startNano, endNano int64) (queryResponse, error) {
	resp := queryResponse{Stats: encodeStats(result.Stats)}
	switch {
	case result.Aggregates != nil:
		resp.Target = "aggregates"
		start, end, hasMore, err := pageBounds(len(result.Aggregates), offset, limit)
		if err != nil {
			return queryResponse{}, err
		}
		resp.Aggregates = encodeAggregates(result.Aggregates[start:end])
		resp.HasMore = hasMore
		if hasMore {
			cursor, encErr := encodeCursor(end, hash, startNano, endNano)
			if encErr != nil {
				return queryResponse{}, encErr
			}
			resp.NextCursor = cursor
		}
	case result.Spans != nil:
		resp.Target = "spans"
		start, end, hasMore, err := pageBounds(len(result.Spans), offset, limit)
		if err != nil {
			return queryResponse{}, err
		}
		resp.Spans = encodeSpans(result.Spans[start:end])
		resp.HasMore = hasMore
		if hasMore {
			cursor, encErr := encodeCursor(end, hash, startNano, endNano)
			if encErr != nil {
				return queryResponse{}, encErr
			}
			resp.NextCursor = cursor
		}
	default:
		resp.Target = "logs"
		start, end, hasMore, err := pageBounds(len(result.Logs), offset, limit)
		if err != nil {
			return queryResponse{}, err
		}
		resp.Logs = encodeLogs(result.Logs[start:end])
		if resp.Logs == nil {
			resp.Logs = []logJSON{}
		}
		resp.HasMore = hasMore
		if hasMore {
			cursor, encErr := encodeCursor(end, hash, startNano, endNano)
			if encErr != nil {
				return queryResponse{}, encErr
			}
			resp.NextCursor = cursor
		}
	}
	return resp, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
