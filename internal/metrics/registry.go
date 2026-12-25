package metrics

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// ContentType is the Prometheus text exposition content type.
	ContentType = "text/plain; version=0.0.4; charset=utf-8"

	metricHTTPRequests = "chronicle_http_requests_total"
	metricHTTPDuration = "chronicle_http_request_duration_seconds"
	metricHTTPInFlight = "chronicle_http_requests_in_flight"
)

// DefaultDurationBuckets are Prometheus-style HTTP latency buckets in seconds.
var DefaultDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Labels is a set of Prometheus label key/value pairs.
type Labels map[string]string

// Registry is a thread-safe Prometheus text exposition registry.
type Registry struct {
	mu         sync.Mutex
	families   map[string]*family
	collectors []func()
}

type metricType string

const (
	typeCounter   metricType = "counter"
	typeGauge     metricType = "gauge"
	typeHistogram metricType = "histogram"
)

type family struct {
	name       string
	help       string
	typ        metricType
	labelNames []string
	buckets    []float64
	series     map[string]*series
}

type series struct {
	labels    []labelPair
	value     float64
	sum       float64
	count     uint64
	bucketHit []uint64
}

type labelPair struct {
	name  string
	value string
}

// NewRegistry constructs an empty registry.
func NewRegistry() *Registry {
	return &Registry{families: make(map[string]*family)}
}

// AddCollector registers a scrape-time callback. Collectors run before each
// exposition so gauges and counters can snapshot live subsystem state.
func (r *Registry) AddCollector(fn func()) {
	if r == nil || fn == nil {
		return
	}
	r.mu.Lock()
	r.collectors = append(r.collectors, fn)
	r.mu.Unlock()
}

// Counter adds delta to a counter series, creating the family if needed.
func (r *Registry) Counter(name, help string, labels Labels, delta float64) {
	r.addSample(name, help, typeCounter, labels, delta, nil)
}

// SetCounter replaces a counter series value. Used for scrape-time totals.
func (r *Registry) SetCounter(name, help string, labels Labels, value float64) {
	r.setSample(name, help, typeCounter, labels, value)
}

// Gauge sets a gauge series, creating the family if needed.
func (r *Registry) Gauge(name, help string, labels Labels, value float64) {
	r.setSample(name, help, typeGauge, labels, value)
}

// AddGauge adds delta to a gauge series.
func (r *Registry) AddGauge(name, help string, labels Labels, delta float64) {
	r.addSample(name, help, typeGauge, labels, delta, nil)
}

// Histogram observes value in a histogram series using DefaultDurationBuckets
// unless the family was created with custom buckets via ObserveHistogramBuckets.
func (r *Registry) Histogram(name, help string, labels Labels, value float64) {
	r.ObserveHistogramBuckets(name, help, labels, value, DefaultDurationBuckets)
}

// ObserveHistogramBuckets observes value using the provided buckets.
func (r *Registry) ObserveHistogramBuckets(name, help string, labels Labels, value float64, buckets []float64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	fam := r.familyLocked(name, help, typeHistogram, labels, buckets)
	s := fam.seriesLocked(labels)
	s.sum += value
	s.count++
	for i, bound := range fam.buckets {
		if value <= bound {
			s.bucketHit[i]++
		}
	}
}

func (r *Registry) addSample(name, help string, typ metricType, labels Labels, delta float64, buckets []float64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	fam := r.familyLocked(name, help, typ, labels, buckets)
	s := fam.seriesLocked(labels)
	s.value += delta
}

func (r *Registry) setSample(name, help string, typ metricType, labels Labels, value float64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	fam := r.familyLocked(name, help, typ, labels, nil)
	s := fam.seriesLocked(labels)
	s.value = value
}

func (r *Registry) familyLocked(name, help string, typ metricType, labels Labels, buckets []float64) *family {
	if r.families == nil {
		r.families = make(map[string]*family)
	}
	fam, ok := r.families[name]
	if !ok {
		fam = &family{
			name:       name,
			help:       help,
			typ:        typ,
			labelNames: sortedLabelNames(labels),
			series:     make(map[string]*series),
		}
		if typ == typeHistogram {
			fam.buckets = normalizeBuckets(buckets)
		}
		r.families[name] = fam
		return fam
	}
	if fam.help == "" && help != "" {
		fam.help = help
	}
	return fam
}

func (f *family) seriesLocked(labels Labels) *series {
	key, pairs := encodeLabels(f.labelNames, labels)
	s, ok := f.series[key]
	if ok {
		return s
	}
	s = &series{labels: pairs}
	if f.typ == typeHistogram {
		s.bucketHit = make([]uint64, len(f.buckets))
	}
	f.series[key] = s
	return s
}

// WritePrometheus writes the registry in Prometheus text exposition format.
func (r *Registry) WritePrometheus(w io.Writer) error {
	if r == nil {
		_, err := io.WriteString(w, "")
		return err
	}
	r.runCollectors()

	r.mu.Lock()
	snapshot := r.snapshotLocked()
	r.mu.Unlock()

	for _, fam := range snapshot {
		if err := writeFamily(w, fam); err != nil {
			return err
		}
	}
	return nil
}

func (r *Registry) runCollectors() {
	r.mu.Lock()
	collectors := append([]func(){}, r.collectors...)
	r.mu.Unlock()
	for _, fn := range collectors {
		fn()
	}
}

func (r *Registry) snapshotLocked() []*family {
	names := make([]string, 0, len(r.families))
	for name := range r.families {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]*family, 0, len(names))
	for _, name := range names {
		src := r.families[name]
		clone := &family{
			name:       src.name,
			help:       src.help,
			typ:        src.typ,
			labelNames: append([]string(nil), src.labelNames...),
			buckets:    append([]float64(nil), src.buckets...),
			series:     make(map[string]*series, len(src.series)),
		}
		keys := make([]string, 0, len(src.series))
		for key := range src.series {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			s := src.series[key]
			copied := &series{
				labels:    append([]labelPair(nil), s.labels...),
				value:     s.value,
				sum:       s.sum,
				count:     s.count,
				bucketHit: append([]uint64(nil), s.bucketHit...),
			}
			clone.series[key] = copied
		}
		// Preserve sorted series order by rewriting series map iteration later.
		clone.series = orderedSeries(clone.series, keys)
		out = append(out, clone)
	}
	return out
}

func orderedSeries(in map[string]*series, keys []string) map[string]*series {
	out := make(map[string]*series, len(keys))
	for _, key := range keys {
		out[key] = in[key]
	}
	return out
}

func writeFamily(w io.Writer, fam *family) error {
	if fam.help != "" {
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n", fam.name, escapeHelp(fam.help)); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "# TYPE %s %s\n", fam.name, fam.typ); err != nil {
		return err
	}

	keys := make([]string, 0, len(fam.series))
	for key := range fam.series {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		s := fam.series[key]
		switch fam.typ {
		case typeHistogram:
			if err := writeHistogram(w, fam, s); err != nil {
				return err
			}
		default:
			if _, err := fmt.Fprintf(w, "%s%s %s\n", fam.name, formatLabels(s.labels, "", ""), formatFloat(s.value)); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeHistogram(w io.Writer, fam *family, s *series) error {
	for i, bound := range fam.buckets {
		count := uint64(0)
		if i < len(s.bucketHit) {
			count = s.bucketHit[i]
		}
		labels := formatLabels(s.labels, "le", formatFloat(bound))
		if _, err := fmt.Fprintf(w, "%s_bucket%s %d\n", fam.name, labels, count); err != nil {
			return err
		}
	}
	infLabels := formatLabels(s.labels, "le", "+Inf")
	if _, err := fmt.Fprintf(w, "%s_bucket%s %d\n", fam.name, infLabels, s.count); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "%s_sum%s %s\n", fam.name, formatLabels(s.labels, "", ""), formatFloat(s.sum)); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "%s_count%s %d\n", fam.name, formatLabels(s.labels, "", ""), s.count)
	return err
}

// Handler serves GET /metrics exposition for this registry.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", ContentType)
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodHead {
			return
		}
		_ = r.WritePrometheus(w)
	})
}

// Instrument wraps next with request counters, a duration histogram, and an
// in-flight gauge. The wrapped ResponseWriter preserves Flusher, Hijacker,
// and Unwrap so streaming and protocol upgrades continue to work.
func (r *Registry) Instrument(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	if r == nil {
		return next
	}
	r.Gauge(metricHTTPInFlight, "In-flight HTTP requests.", nil, 0)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.AddGauge(metricHTTPInFlight, "In-flight HTTP requests.", nil, 1)
		start := time.Now()
		rw := wrapResponseWriter(w)
		next.ServeHTTP(rw, req)
		elapsed := time.Since(start).Seconds()
		r.AddGauge(metricHTTPInFlight, "In-flight HTTP requests.", nil, -1)

		route := routeLabel(req)
		status := strconv.Itoa(rw.statusCode())
		r.Counter(metricHTTPRequests, "Total HTTP requests.", Labels{
			"method": req.Method,
			"route":  route,
			"status": status,
		}, 1)
		r.Histogram(metricHTTPDuration, "HTTP request duration in seconds.", Labels{
			"method": req.Method,
			"route":  route,
		}, elapsed)
	})
}

// NormalizeRoute collapses dynamic path segments so metric cardinality stays
// bounded. Known Chronicle routes become templates such as
// /v1/traces/{trace_id} and /v1/alerts/rules/{id}.
func NormalizeRoute(path string) string {
	if path == "" {
		return "/"
	}
	if path != "/" {
		path = strings.TrimRight(path, "/")
		if path == "" {
			path = "/"
		}
	}
	parts := strings.Split(path, "/")
	if len(parts) == 4 && parts[1] == "v1" && parts[2] == "traces" && parts[3] != "" {
		return "/v1/traces/{trace_id}"
	}
	if len(parts) >= 5 && parts[1] == "v1" && parts[2] == "alerts" && parts[3] == "rules" && parts[4] != "" {
		if len(parts) == 5 {
			return "/v1/alerts/rules/{id}"
		}
		if len(parts) == 6 && parts[5] == "evaluate" {
			return "/v1/alerts/rules/{id}/evaluate"
		}
	}
	return path
}

func routeLabel(req *http.Request) string {
	if req == nil || req.URL == nil {
		return "/"
	}
	return NormalizeRoute(req.URL.Path)
}

type instrumentedWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func wrapResponseWriter(w http.ResponseWriter) *instrumentedWriter {
	return &instrumentedWriter{ResponseWriter: w, status: http.StatusOK}
}

func (w *instrumentedWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.status = code
	w.wrote = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *instrumentedWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

func (w *instrumentedWriter) Flush() {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *instrumentedWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("metrics: response writer does not support hijacking")
	}
	if !w.wrote {
		w.status = http.StatusSwitchingProtocols
		w.wrote = true
	}
	return hj.Hijack()
}

func (w *instrumentedWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *instrumentedWriter) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

func sortedLabelNames(labels Labels) []string {
	if len(labels) == 0 {
		return nil
	}
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func encodeLabels(names []string, labels Labels) (string, []labelPair) {
	if len(names) == 0 && len(labels) > 0 {
		names = sortedLabelNames(labels)
	}
	pairs := make([]labelPair, 0, len(names))
	var b strings.Builder
	for i, name := range names {
		value := ""
		if labels != nil {
			value = labels[name]
		}
		pairs = append(pairs, labelPair{name: name, value: value})
		if i > 0 {
			b.WriteByte(0)
		}
		b.WriteString(name)
		b.WriteByte(0)
		b.WriteString(value)
	}
	return b.String(), pairs
}

func formatLabels(pairs []labelPair, extraName, extraValue string) string {
	if len(pairs) == 0 && extraName == "" {
		return ""
	}
	all := append([]labelPair(nil), pairs...)
	if extraName != "" {
		all = append(all, labelPair{name: extraName, value: extraValue})
		sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, pair := range all {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(pair.name)
		b.WriteString(`="`)
		b.WriteString(escapeLabel(pair.value))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

func escapeHelp(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}

func formatFloat(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	if math.IsInf(v, -1) {
		return "-Inf"
	}
	if math.IsNaN(v) {
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func normalizeBuckets(buckets []float64) []float64 {
	if len(buckets) == 0 {
		buckets = DefaultDurationBuckets
	}
	out := append([]float64(nil), buckets...)
	sort.Float64s(out)
	uniq := out[:0]
	for _, b := range out {
		if math.IsInf(b, 0) || math.IsNaN(b) {
			continue
		}
		if len(uniq) == 0 || uniq[len(uniq)-1] != b {
			uniq = append(uniq, b)
		}
	}
	if len(uniq) == 0 {
		return append([]float64(nil), DefaultDurationBuckets...)
	}
	return uniq
}
