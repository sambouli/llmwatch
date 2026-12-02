package main

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// Sample is one observation of one series at one instant, as produced by a
// poller. The store does NOT keep one of these per point: it splits each batch
// into per-series columns, because a per-point label map cost ~300 B and
// dominated memory (1.6M points -> 733 MB heap).
type Sample struct {
	TSMs   int64             `json:"ts_ms"`
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Value  float64           `json:"value"`
}

func (s Sample) TS() time.Time { return time.UnixMilli(s.TSMs) }

// TargetState is the last scrape result for a target.
type TargetState struct {
	Name       string            `json:"name"`
	Kind       TargetKind        `json:"kind"`
	URL        string            `json:"url"`
	Labels     map[string]string `json:"labels,omitempty"`
	Up         bool              `json:"up"`
	Error      string            `json:"error,omitempty"`
	ScrapedAt  time.Time         `json:"scraped_at"`
	DurationMs int64             `json:"duration_ms"`
	Series     int               `json:"series"`
	// Info holds non-numeric facts from the last poll (model names, versions).
	Info map[string]string `json:"info,omitempty"`
}

// series is one stored time series in column form: labels are held once, and
// the points are two flat arrays (8 B per point) instead of a struct per point.
const (
	maxPointsPerSeries = 20000
	trimSlack          = 256
)

type series struct {
	name      string
	labels    map[string]string
	ts        []int64
	values    []float64
	lastPrune int64 // unix ms of the last expiry sweep (see addSeriesLocked)
}

// Store keeps a bounded ring per (target, series key) and the last state per
// target. Everything is in memory: retention hours, not history.
type Store struct {
	mu         sync.RWMutex
	retention  time.Duration
	series     map[string]*series // key: target|name|labels-canonical
	states     map[string]*TargetState
	introspect map[float64]int // bucket -> count of scrapes slower than bucket seconds
}

func NewStore(retention Duration) *Store {
	return &Store{
		retention: retention.Duration(),
		series:    map[string]*series{},
		states:    map[string]*TargetState{},
	}
}

func seriesKey(target, name string, labels map[string]string) string {
	if len(labels) == 0 {
		return target + "|" + name + "|"
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(target)
	b.WriteByte('|')
	b.WriteString(name)
	b.WriteByte('|')
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
		b.WriteByte(',')
	}
	return b.String()
}

// AddSeries replaces the whole set for one scrape of one target. Counter-style
// raw values are stored as-is; rate math happens at read time.
func (s *Store) AddSeries(target string, samples []Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addSeriesLocked(target, samples, false)
}

// LoadHistorical replays persisted samples at startup. Unlike a live scrape
// it must NOT drop series that the replay hasn't reached yet — those are
// still alive and will be re-reported by the first scrape.
func (s *Store) LoadHistorical(target string, samples []Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addSeriesLocked(target, samples, true)
}

// Compact re-buckets every series by age: the last hour keeps every point
// (15 s scrapes), the last day one per minute, everything older one per five
// minutes. At 30-day retention that is ~10k points per series instead of 172k,
// and counter rate math still works because it only uses window endpoints.
// Run once after the journal replay and then hourly — NOT per appended batch.
func (s *Store) Compact() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	for _, sr := range s.series {
		sr.compact(now)
	}
}

// bucketMs is the downsampling width for a point of the given age.
func bucketMs(ageMs int64) int64 {
	switch {
	case ageMs < int64(time.Hour/time.Millisecond):
		return 15_000
	case ageMs < int64(24*time.Hour/time.Millisecond):
		return 60_000
	default:
		return 300_000
	}
}

func (sr *series) compact(now int64) {
	n := len(sr.ts)
	if n == 0 {
		return
	}
	ts := make([]int64, 0, n)
	vals := make([]float64, 0, n)
	var curBucket int64 = -1
	for i := 0; i < n; i++ {
		b := (now - sr.ts[i]) / bucketMs(now-sr.ts[i])
		if b == curBucket {
			// Same bucket: keep the newer point (last value wins).
			ts[len(ts)-1] = sr.ts[i]
			vals[len(vals)-1] = sr.values[i]
			continue
		}
		curBucket = b
		ts = append(ts, sr.ts[i])
		vals = append(vals, sr.values[i])
	}
	sr.ts, sr.values = ts, vals
}

func (s *Store) addSeriesLocked(target string, samples []Sample, loading bool) {
	cutoff := time.Now().Add(-s.retention).UnixMilli()
	seen := map[string]bool{}
	for _, sm := range samples {
		key := seriesKey(target, sm.Name, sm.Labels)
		seen[key] = true
		sr := s.series[key]
		if sr == nil {
			sr = &series{name: sm.Name, labels: sm.Labels}
			s.series[key] = sr
		}
		if n := len(sr.ts); n > 0 {
			// Gauges are instantaneous observations: re-reporting the same
			// value adds no information. Counters (_total/_count/_sum) always
			// keep their staircase — rate math needs every point.
			if !isCounter(sm.Name) && sr.values[n-1] == sm.Value {
				sr.ts[n-1] = sm.TSMs // "last seen", not "last change"
				continue
			}
			if sm.TSMs <= sr.ts[n-1] {
				continue
			}
		}
		sr.ts = append(sr.ts, sm.TSMs)
		sr.values = append(sr.values, sm.Value)
		// Trim in batches, never per point: copying the arrays on every append
		// is quadratic once a series is at its cap (that alone burned GBs
		// during a 5.8M-point journal replay). A lag of up to 256 stale points
		// per series is irrelevant next to a 20k cap.
		if n := len(sr.ts); n > maxPointsPerSeries+trimSlack {
			over := n - maxPointsPerSeries
			sr.ts = append(make([]int64, 0, maxPointsPerSeries), sr.ts[over:]...)
			sr.values = append(make([]float64, 0, maxPointsPerSeries), sr.values[over:]...)
		} else if now := time.Now().UnixMilli(); now-sr.lastPrune > 60000 {
			// Expiry sweep, at most once a minute per series. A re-headed
			// slice keeps the evicted points reachable, so copy instead.
			if drop := sort.Search(n, func(i int) bool { return sr.ts[i] >= cutoff }); drop > 0 {
				sr.ts = append(make([]int64, 0, n-drop), sr.ts[drop:]...)
				sr.values = append(make([]float64, 0, n-drop), sr.values[drop:]...)
			}
			sr.lastPrune = now
		}
	}
	// Drop series that vanished from the last scrape (engine restarted with a
	// different label set) so stale lines don't haunt the dashboard. During a
	// startup replay this would delete everything not yet replayed, so skip.
	if !loading {
		prefix := target + "|"
		for k := range s.series {
			if strings.HasPrefix(k, prefix) && !seen[k] {
				delete(s.series, k)
			}
		}
	}
}

func (s *Store) SetState(st *TargetState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[st.Name] = st
}

func (s *Store) States() []*TargetState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*TargetState, 0, len(s.states))
	for _, st := range s.states {
		cp := *st
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// SeriesView is one series flattened for JSON.
type SeriesView struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	TS     []int64           `json:"ts"`
	Values []float64         `json:"values"`
	Last   float64           `json:"last"`
	LastTS int64             `json:"last_ts"`
	PerSec float64           `json:"per_sec,omitempty"` // counter rate over the window
}

// Windowed returns series for a target (all targets when target=="") limited
// to [from, to] in UnixMilli. Binary search + copy, so the dashboard never
// needs to serialize the full history.
func (s *Store) Windowed(target string, from, to int64) map[string][]SeriesView {
	if now := time.Now().UnixMilli(); to > now {
		to = now
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string][]SeriesView{}
	prefix := ""
	if target != "" {
		prefix = target + "|"
	}
	for key, sr := range s.series {
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		n := len(sr.ts)
		if n == 0 {
			continue
		}
		tgt := key[:strings.IndexByte(key, '|')]
		// Carry in the last point at or before `from` so the line reaches the
		// left edge of the chart.
		lo := sort.Search(n, func(i int) bool { return sr.ts[i] > from })
		if lo > 0 {
			lo--
		}
		hi := sort.Search(n, func(i int) bool { return sr.ts[i] > to })
		if hi <= lo {
			continue
		}
		view := SeriesView{
			Name:   sr.name,
			Labels: sr.labels,
			Last:   sr.values[n-1],
			LastTS: sr.ts[n-1],
			TS:     append([]int64(nil), sr.ts[lo:hi]...),
			Values: append([]float64(nil), sr.values[lo:hi]...),
		}
		if dt := view.TS[len(view.TS)-1] - view.TS[0]; dt > 0 && isCounter(sr.name) {
			view.PerSec = (view.Values[len(view.Values)-1] - view.Values[0]) / (float64(dt) / 1000)
		}
		out[tgt] = append(out[tgt], view)
	}
	return out
}

// Snapshot returns every series (or every series of one target) with its full
// history, oldest→newest, plus a per-second rate for monotonic counters.
func (s *Store) Snapshot(target string) map[string][]SeriesView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string][]SeriesView{}
	prefix := ""
	if target != "" {
		prefix = target + "|"
	}
	for key, sr := range s.series {
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		n := len(sr.ts)
		if n == 0 {
			continue
		}
		tgt := key[:strings.IndexByte(key, '|')]
		view := SeriesView{
			Name:   sr.name,
			Labels: sr.labels,
			Last:   sr.values[n-1],
			LastTS: sr.ts[n-1],
			TS:     append([]int64(nil), sr.ts...),
			Values: append([]float64(nil), sr.values...),
		}
		if n >= 2 {
			dt := float64(sr.ts[n-1]-sr.ts[0]) / 1000
			if dv := sr.values[n-1] - sr.values[0]; dt > 0 && dv >= 0 && isCounter(sr.name) {
				view.PerSec = dv / dt
			}
		}
		out[tgt] = append(out[tgt], view)
	}
	for tgt := range out {
		sort.Slice(out[tgt], func(i, j int) bool {
			a, b := out[tgt][i], out[tgt][j]
			if a.Name != b.Name {
				return a.Name < b.Name
			}
			return seriesKey("", a.Name, a.Labels) < seriesKey("", b.Name, b.Labels)
		})
	}
	return out
}

// isRateSeries marks the monotonic token/request counters whose full
// staircase is needed on the dashboard. Everything else (histogram sums,
// latency observations, gauges) is downsampled to one point per minute.
func isRateSeries(name string) bool {
	for _, suffix := range []string{
		"tokens_total", "requests_total", "errors_total", "preemptions_total",
		"drafted_total", "accepted_total", "hits_total", "queries_total",
		"success_total", "drafts_total", "tokens_by_source_total",
	} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

// isCounter decides whether a per-second rate is meaningful for a name.
func isCounter(name string) bool {
	return strings.HasSuffix(name, "_total") || strings.HasSuffix(name, "_count") ||
		strings.HasSuffix(name, "_sum")
}
