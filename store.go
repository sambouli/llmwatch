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
} // AddSeries replaces the whole set for one scrape of one target. Counter-style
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
		// Replace the whole set for one scrape of one target. Counter-style
		// raw values are stored as-is; rate math happens at read time.
		sr := s.series[key]
		if sr == nil {
			// Copy the labels: the caller may reuse its map across scrapes,
			// and a series keyed on a mutated map stops matching its own
			// duration partner (_sum/_count) forever.
			lb := make(map[string]string, len(sm.Labels))
			for k, v := range sm.Labels {
				lb[k] = v
			}
			sr = &series{name: sm.Name, labels: lb}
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
	// kind tells the dashboard how to read the line: "counter" (raw is a
	// running total; the line is the per-bucket rate), "duration" (_sum/_count
	// pairs, per-bucket mean), or "gauge" (per-bucket mean of raw).
	Kind string `json:"kind,omitempty"`
	// LastRate is the rate/duration/gauge value at LastTS in the same unit
	// as Values — the number a human wants to see, never the running total.
	LastRate float64 `json:"last_rate"`
	// PerSec is the rate of the newest point vs the one before it (only for
	// counters; 0 otherwise).
	PerSec float64 `json:"per_sec,omitempty"`
}

// windowBuckets is the number of points a window is reduced to: enough to
// read the trend, few enough that every chart is redrawn every refresh
// without a decimation pass.
const windowBuckets = 60

// durationPair maps a histogram's _sum to its _count for mean-of-duration
// series. Both families are scraped together, so the count is always there.
var durationPair = map[string]string{
	"tensorfold_request_latency_seconds_sum":     "tensorfold_request_latency_seconds_count",
	"tensorfold_request_decode_seconds_sum":      "tensorfold_request_decode_seconds_count",
	"tensorfold_time_to_first_token_seconds_sum": "tensorfold_time_to_first_token_seconds_count",
}

// durationKind marks a series as a duration mean (a _sum paired with a
// _count). It is never meaningful as a raw accumulation.
func durationKind(name string) bool {
	_, ok := durationPair[name]
	return ok || strings.HasSuffix(name, "_seconds_sum")
}

// magnitudeKind marks series whose value is a size or a count of tokens,
// where a bucket mean is meaningless (a mean of 1 GiB and 0 reads 512 MiB).
func magnitudeKind(name string) bool {
	return strings.HasSuffix(name, "_bytes") || strings.HasSuffix(name, "_tokens") ||
		strings.HasSuffix(name, "_gib")
}

// gaugeNamedTotal lists families that end in _total but are gauges: TensorFold
// publishes prompt_tokens_total and generation_tokens_total as "of finished
// requests", i.e. a monotonic-ish count that resets on restart, and a rate of
// it is not what a human wants to read.
var gaugeNamedTotal = map[string]bool{
	"tensorfold_prompt_tokens_total":     true,
	"tensorfold_generation_tokens_total": true,
}

// seriesKind labels the series for the dashboard.
func seriesKind(name string) string {
	switch {
	case gaugeNamedTotal[name]:
		return "magnitude"
	case durationKind(name):
		return "duration"
	case magnitudeKind(name):
		return "magnitude"
	case isCounter(name):
		return "counter"
	}
	return "gauge"
}

// Windowed returns series for a target (all targets when target=="") limited
// to [from, to] in UnixMilli, reduced to windowBuckets points.
//
// The reduction is the whole point: a running total is not a chart. Counters
// become a per-bucket rate (Δ/Δt), _sum/_count pairs become the mean duration
// of that bucket, gauges become the bucket mean. Every point is therefore an
// instantaneous quantity a human can read, and the y-axis never drifts
// upward on refresh the way a cumulative counter does.
func (s *Store) Windowed(target string, from, to int64) map[string][]SeriesView {
	in := SnapshotWindow{}
	s.mu.RLock()
	for key, sr := range s.series {
		tgt := key[:strings.IndexByte(key, '|')]
		if target != "" && tgt != target {
			continue
		}
		if len(sr.ts) == 0 {
			continue
		}
		in[tgt] = append(in[tgt], &windowSeries{
			name: sr.name, labels: sr.labels,
			ts: sr.ts, values: sr.values,
		})
	}
	s.mu.RUnlock()
	return WindowedViews(in, target, from, to)
}

// SnapshotWindow is one target's series as raw columns, either live from the
// Store or read back from the journal for a long window.
type SnapshotWindow map[string][]*windowSeries

type windowSeries struct {
	name   string
	labels map[string]string
	ts     []int64
	values []float64
}

// WindowedViews turns raw series columns into the dashboard's aggregates:
// ~60 buckets per series, counters as Δ/Δt, histogram _sum/_count pairs as the
// bucket's mean duration, gauges as the bucket mean. Long windows are read
// from disk this way; the memory store and the journal share the code so the
// two paths cannot drift.
func WindowedViews(in SnapshotWindow, target string, from, to int64) map[string][]SeriesView {
	if now := time.Now().UnixMilli(); to > now {
		to = now
	}
	if to <= from {
		return map[string][]SeriesView{}
	}
	out := map[string][]SeriesView{}
	// Buckets are aligned to absolute time (ts/width), not to the window
	// start: an instant always lands in the same bucket, and the timestamps
	// the client is given are the bucket starts, so the line does not creep
	// on refresh. Snap the width to a human duration first, otherwise the
	// 1-2% drift of a raw division keeps re-cutting every edge.
	width := bucketWidthMs(from, to)
	b0 := bucketIndex(from, width)
	for tgt, list := range in {
		if target != "" && tgt != target {
			continue
		}
		index := make(map[string]*windowSeries, len(list))
		for _, sr := range list {
			index[seriesKey(tgt, sr.name, sr.labels)] = sr
		}
		for _, sr := range list {
			n := len(sr.ts)
			if n == 0 {
				continue
			}
			// Carry in the last point at or before `from` so a counter's first
			// bucket still has a left edge to difference against.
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
				Kind:   seriesKind(sr.name),
			}
			switch view.Kind {
			case "duration":
				// Mean duration per bucket: (Σ_sum/Σ_count) over the bucket.
				// Both halves are monotonic, so the pair is a proper ratio —
				// sum alone is a number nobody can read.
				cntName, ok := durationPair[sr.name]
				if !ok {
					cntName = strings.TrimSuffix(sr.name, "_sum") + "_count"
				}
				cnt := index[seriesKey(tgt, cntName, sr.labels)]
				if cnt == nil || len(cnt.ts) == 0 {
					continue
				}
				view.TS, view.Values = ratioBuckets(sr.ts[lo:hi], sr.values[lo:hi],
					cnt.ts, cnt.values, width, b0, true)
			case "counter":
				view.TS, view.Values = ratioBuckets(sr.ts[lo:hi], sr.values[lo:hi],
					nil, nil, width, b0, false)
			case "magnitude":
				// Size/count gauge: the LATEST observation per bucket, not the
				// max (a max would hide the recycler reclaiming space and show
				// a disk that never shrinks) and not the mean (averaging 1 GiB
				// with 0 reads "512 MiB" for a disk not sampled yet).
				view.TS, view.Values = lastBuckets(sr.ts[lo:hi], sr.values[lo:hi], width, b0)
			default:
				// Gauge: bucket mean. A sampled instantaneous value is a step
				// function, so the mean over the bucket is the honest aggregate.
				view.TS, view.Values = meanBuckets(sr.ts[lo:hi], sr.values[lo:hi], width, b0)
			}
			if len(view.Values) > 0 {
				view.LastRate = view.Values[len(view.Values)-1]
				if view.Kind == "gauge" || view.Kind == "magnitude" {
					// A gauge's "now" is the newest observation, not the last
					// bucket's mean: free RAM must not read as a 60 s average.
					view.LastRate = view.Last
				}
				if view.Kind == "counter" {
					// A counter whose newest point is past `to` (the live tail)
					// has no in-window bucket for that point: report its newest
					// observed delta rather than the window's last bucket.
					tail := sr.ts[n-1]
					if tail > to && n > 1 {
						if dt := float64(tail-sr.ts[n-2]) / 1000; dt > 0 {
							dv := sr.values[n-1] - sr.values[n-2]
							if dv < 0 {
								dv = sr.values[n-1]
							}
							view.LastRate = dv / dt
						}
					}
					if len(view.Values) > 1 {
						view.PerSec = view.LastRate
					}
				}
			}
			out[tgt] = append(out[tgt], view)
		}
	}
	return out
}

// bucketWidthMs is the width every series is aggregated at for [from, to]:
// about windowBuckets points, snapped to a human duration (2s…12h) so bucket
// edges stay put across scrapes and across the range buttons. Short windows
// never bucket finer than one scrape interval, otherwise consecutive scrapes
// collapse into one bucket.
func bucketWidthMs(from, to int64) int64 {
	w := snapBucketMs((to - from) / windowBuckets)
	if w < 8 {
		w = 8000
	}
	return w
}

// snapBucketMs rounds a raw bucket width to a standard duration so bucket
// edges stay put across scrapes and across the range buttons.
func snapBucketMs(w int64) int64 {
	steps := []int64{2_000, 5_000, 10_000, 15_000, 30_000, 60_000, 120_000, 300_000,
		600_000, 900_000, 1_800_000, 3_600_000, 7_200_000, 14_400_000, 21_600_000, 43_200_000}
	for _, st := range steps {
		if w <= st {
			return st
		}
	}
	return steps[len(steps)-1]
}

// bucketIndex buckets an instant. Only buckets whose start is inside the
// window are emitted: one starting before `from` would show a rate computed
// against a point the user did not ask for.
func bucketIndex(ts, width int64) int64 { return ts / width }

// ratioBuckets turns a monotonic series (a counter, or a histogram _sum paired
// with its _count) into per-bucket values: Δvalue/Δt seconds for a counter,
// Δsum/Δcount seconds for a duration pair. Buckets with no increase are
// skipped only for durations (a zero denominator means no requests finished,
// not "instantaneous"); a counter flat over a bucket yields an honest 0.
func ratioBuckets(ts []int64, vals []float64, cntTS []int64, cntVals []float64, width, b0 int64, isDuration bool) ([]int64, []float64) {
	outTS := make([]int64, 0, windowBuckets)
	outVals := make([]float64, 0, windowBuckets)
	if len(ts) == 0 {
		return outTS, outVals
	}
	last := map[int64]int{}
	for i, t := range ts {
		last[bucketIndex(t, width)] = i
	}
	order := make([]int64, 0, len(last))
	for b := range last {
		if b >= b0 {
			order = append(order, b)
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	var prevV float64
	var prevT int64
	for k, b := range order {
		i := last[b]
		if k == 0 {
			prevV, prevT = vals[i], ts[i]
			continue
		}
		dt := float64(ts[i]-prevT) / 1000
		if dt <= 0 {
			prevV, prevT = vals[i], ts[i]
			continue
		}
		dv := vals[i] - prevV
		if isDuration {
			dc := countAt(cntTS, cntVals, ts[i]) - countAt(cntTS, cntVals, prevT)
			if dc <= 0 {
				// No request finished in this bucket, so there is no mean
				// duration to report. A gap is not a zero.
				prevV, prevT = vals[i], ts[i]
				continue
			}
			outTS = append(outTS, b*width)
			outVals = append(outVals, dv/dc)
		} else {
			if dv < 0 {
				// Counter reset (engine restart): the drop is not negative
				// traffic, the series restarted from zero.
				dv = vals[i]
			}
			outTS = append(outTS, b*width)
			outVals = append(outVals, dv/dt)
		}
		prevV, prevT = vals[i], ts[i]
	}
	return outTS, outVals
}

// countAt is the last _count value at or before t.
func countAt(cntTS []int64, cntVals []float64, t int64) float64 {
	i := sort.Search(len(cntTS), func(i int) bool { return cntTS[i] > t })
	if i == 0 {
		return 0
	}
	return cntVals[i-1]
}

// meanBuckets reduces a sampled gauge to one mean per bucket. A sampled
// instantaneous value is a step function, so the mean over the bucket is the
// honest aggregate; a bucket holding a single sample is that sample.
// maxBuckets keeps the largest observation in each bucket: the honest
// aggregate for a size or token count that only moves upward.
// lastBuckets keeps the newest observation in each bucket: the honest
// aggregate for a size or a count of tokens, which moves in both directions
// but is never meaningful averaged.
func lastBuckets(ts []int64, vals []float64, width, b0 int64) ([]int64, []float64) {
	outTS := make([]int64, 0, windowBuckets)
	outVals := make([]float64, 0, windowBuckets)
	last := int64(-1)
	for i, t := range ts {
		b := bucketIndex(t, width)
		if b != last {
			outTS = append(outTS, b0+(b-b0)*width)
			outVals = append(outVals, vals[i])
			last = b
			continue
		}
		outVals[len(outVals)-1] = vals[i]
	}
	return outTS, outVals
}

// maxBuckets keeps the largest observation in each bucket.
func maxBuckets(ts []int64, vals []float64, width, b0 int64) ([]int64, []float64) {
	outTS := make([]int64, 0, windowBuckets)
	outVals := make([]float64, 0, windowBuckets)
	if len(ts) == 0 {
		return outTS, outVals
	}
	last := int64(-1)
	for i, t := range ts {
		b := bucketIndex(t, width)
		if b != last {
			outTS = append(outTS, b0+(b-b0)*width)
			outVals = append(outVals, vals[i])
			last = b
			continue
		}
		if vals[i] > outVals[len(outVals)-1] {
			outVals[len(outVals)-1] = vals[i]
		}
	}
	return outTS, outVals
}

func meanBuckets(ts []int64, vals []float64, width, b0 int64) ([]int64, []float64) {
	type acc struct {
		sum  float64
		n    int
		at   int64
		buck int64
	}
	var cur *acc
	outTS := make([]int64, 0, windowBuckets)
	outVals := make([]float64, 0, windowBuckets)
	flush := func() {
		if cur != nil {
			outTS = append(outTS, cur.at)
			outVals = append(outVals, cur.sum/float64(cur.n))
		}
	}
	for i, t := range ts {
		b := bucketIndex(t, width)
		if b < b0 {
			continue
		}
		if cur == nil || cur.buck != b {
			flush()
			cur = &acc{buck: b}
		}
		cur.sum += vals[i]
		cur.n++
		cur.at = b * width
	}
	flush()
	return outTS, outVals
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
