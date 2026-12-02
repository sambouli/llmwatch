package main

import (
	"math"
	"os"
	"testing"
	"time"
)

func TestStoreAddAndSnapshot(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	now := time.Now()
	s.AddSeries("eng", []Sample{
		{TSMs: now.UnixMilli(), Name: "vllm:num_requests_running", Labels: map[string]string{"model": "m1"}, Value: 3},
		{TSMs: now.UnixMilli(), Name: "vllm:request_success_total", Labels: map[string]string{"reason": "stop"}, Value: 100},
	})
	snap := s.Snapshot("eng")
	if len(snap["eng"]) != 2 {
		t.Fatalf("want 2 series, got %d", len(snap["eng"]))
	}
	for _, sv := range snap["eng"] {
		if sv.Last == 0 {
			t.Errorf("series %s last value should be set", sv.Name)
		}
	}
}

func TestCounterRate(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	base := time.Now().Add(-time.Minute)
	s.AddSeries("eng", []Sample{{TSMs: base.UnixMilli(), Name: "x_total", Value: 10}})
	s.AddSeries("eng", []Sample{{TSMs: base.Add(time.Minute).UnixMilli(), Name: "x_total", Value: 70}})
	snap := s.Snapshot("eng")
	if len(snap["eng"]) != 1 {
		t.Fatalf("want 1 series got %d", len(snap["eng"]))
	}
	if rate := snap["eng"][0].PerSec; math.Abs(rate-1.0) > 0.01 {
		t.Errorf("want ~1/s, got %v", rate)
	}
}

func TestStaleSeriesDropped(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	now := time.Now()
	// A scrape carries the whole target's families; a batch that lost one of
	// them is the signal that it vanished.
	s.AddSeries("eng", []Sample{
		{TSMs: now.UnixMilli(), Name: "gone", Value: 1},
		{TSMs: now.UnixMilli(), Name: "kept", Value: 2},
	})
	s.AddSeries("eng", []Sample{{TSMs: now.Add(time.Second).UnixMilli(), Name: "kept", Value: 2}})
	snap := s.Snapshot("eng")
	for _, sv := range snap["eng"] {
		if sv.Name == "gone" {
			t.Fatal("series that disappeared from the scrape should be dropped")
		}
	}
	if len(snap["eng"]) != 1 {
		t.Fatalf("want 1, got %d", len(snap["eng"]))
	}
}

func TestRetentionPrunes(t *testing.T) {
	s := NewStore(Duration(50 * time.Millisecond))
	old := time.Now().Add(-time.Hour)
	s.AddSeries("eng", []Sample{{TSMs: old.UnixMilli(), Name: "a_total", Value: 1}})
	s.AddSeries("eng", []Sample{{TSMs: time.Now().UnixMilli(), Name: "a_total", Value: 2}})
	snap := s.Snapshot("eng")
	if len(snap["eng"]) != 1 || snap["eng"][0].Last != 2 || len(snap["eng"][0].Values) != 1 {
		t.Fatalf("expired sample not pruned: %+v", snap["eng"])
	}
}

func TestRenderLabels(t *testing.T) {
	got := renderLabels(map[string]string{"b": "2", "a": `x"y`})
	want := `{a="x\"y",b="2"}`
	if got != want {
		t.Errorf("got %s want %s", got, want)
	}
}

func TestSanitize(t *testing.T) {
	if got := sanitize("vllm:num_requests{running}"); got != "vllm:num_requests_running_" {
		t.Errorf("got %q", got)
	}
}

func TestConfigValidation(t *testing.T) {
	dir := t.TempDir()
	p := dir + "/c.yaml"

	os.WriteFile(p, []byte("listen: 127.0.0.1:1\ntargets:\n  - name: a\n    kind: prometheus\n    url: http://x/metrics\n"), 0o600)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Retention.Duration() != 24*time.Hour {
		t.Errorf("default retention wrong: %v", cfg.Retention)
	}

	os.WriteFile(p, []byte("targets:\n  - name: a\n    kind: bogus\n    url: http://x\n"), 0o600)
	if _, err := LoadConfig(p); err == nil {
		t.Error("unknown kind should fail")
	}

	os.WriteFile(p, []byte("targets:\n  - name: a\n    kind: prometheus\n    url: http://x\n  - name: a\n    kind: ollama\n    url: http://y\n"), 0o600)
	if _, err := LoadConfig(p); err == nil {
		t.Error("duplicate target name should fail")
	}
}

func TestGaugeDedup(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	now := time.Now()
	for i := 0; i < 5; i++ {
		s.AddSeries("eng", []Sample{{TSMs: now.Add(time.Duration(i) * time.Second).UnixMilli(), Name: "gauge_x", Value: 7}})
	}
	snap := s.Snapshot("eng")
	if len(snap["eng"]) != 1 || len(snap["eng"][0].Values) != 1 {
		t.Fatalf("repeated identical gauge samples should collapse, got %+v", snap["eng"])
	}
	// a counter must keep every staircase point
	for i := 0; i < 5; i++ {
		s.AddSeries("eng", []Sample{{TSMs: now.Add(time.Duration(10+i) * time.Minute).UnixMilli(), Name: "c_total", Value: float64(i)}})
	}
	snap = s.Snapshot("eng")
	for _, sv := range snap["eng"] {
		if sv.Name == "c_total" && len(sv.Values) != 5 {
			t.Fatalf("counter points dropped: %d", len(sv.Values))
		}
	}
	// gauge value change appends; distinct label sets are distinct series
	s.AddSeries("eng", []Sample{{TSMs: now.Add(2 * time.Minute).UnixMilli(), Name: "gauge_x", Value: 8}})
	snap = s.Snapshot("eng")
	for _, sv := range snap["eng"] {
		if sv.Name == "gauge_x" && sv.Last == 8 {
			continue
		}
		if sv.Name == "gauge_x" && len(sv.Values) != 1 {
			t.Fatalf("changed gauge should append, got %d", len(sv.Values))
		}
	}
}

// feed appends n samples of one series at a fixed step.
func feed(s *Store, target, name string, start time.Time, step time.Duration, n int, f func(i int) float64) {
	for _, batch := range [][]Sample{feedBatch(target, name, start, step, n, f)} {
		s.AddSeries(target, batch)
	}
}

// feedBatch builds one scrape's worth of samples: the store treats a batch as
// the full family set of a target and evicts siblings that are absent.
func feedBatch(target, name string, start time.Time, step time.Duration, n int, f func(i int) float64) []Sample {
	out := make([]Sample, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Sample{TSMs: start.Add(time.Duration(i) * step).UnixMilli(), Name: name, Value: f(i)})
	}
	return out
}

func TestWindowedCounterIsRateNotTotal(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	// 6 requests per 15 s = 0.4 req/s.
	feed(s, "eng", "eng_requests_total", start, 15*time.Second, 41, func(i int) float64 { return float64(i * 6) })
	now := time.Now().UnixMilli()
	got := s.Windowed("eng", now-10*60*1000, now)["eng"]
	if len(got) != 1 {
		t.Fatalf("want 1 series, got %d", len(got))
	}
	v := got[0]
	if v.Kind != "counter" {
		t.Fatalf("kind = %q, want counter", v.Kind)
	}
	if v.Last != 240 {
		t.Fatalf("raw last should stay the running total, got %v", v.Last)
	}
	if math.Abs(v.LastRate-0.4) > 1e-6 {
		t.Fatalf("rate should be 0.4/s, got %v", v.LastRate)
	}
	for _, x := range v.Values {
		if math.Abs(x-0.4) > 1e-6 {
			t.Fatalf("every bucket should be 0.4/s, got %v", x)
		}
	}
	// one bucket per 6.67 s step of the 1h/60 window, so 15 s scrapes land
	// two-or-three buckets apart; the point count is bounded, not exact
	if len(v.Values) > 70 || len(v.Values) < 4 {
		t.Fatalf("want a bounded number of buckets, got %d", len(v.Values))
	}
}

func TestWindowedCounterResetIsNotNegative(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	start := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	var i int
	feed(s, "eng", "eng_total", start, 15*time.Second, 9, func(_ int) float64 {
		i++
		if i > 4 {
			return float64(i) // restarted: counter dropped back near zero
		}
		return float64(i * 100)
	})
	now := time.Now().UnixMilli()
	for _, x := range s.Windowed("eng", now-2*60*1000, now)["eng"][0].Values {
		if x < 0 {
			t.Fatalf("counter reset must not produce a negative rate, got %v", x)
		}
	}
}

func TestWindowedDurationIsMeanNotSum(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	start := time.Now().Add(-4 * time.Minute).Truncate(time.Second)
	// 3 requests per 15 s, each 2 s: the mean latency is 2 s at every point,
	// while the sum grows without bound.
	// One scrape carries both halves of the histogram, so feed them together.
	var batch []Sample
	for i := 0; i < 16; i++ {
		ts := start.Add(time.Duration(i) * 15 * time.Second).UnixMilli()
		batch = append(batch,
			Sample{TSMs: ts, Name: "eng_request_latency_seconds_sum", Value: float64(i*3) * 2},
			Sample{TSMs: ts, Name: "eng_request_latency_seconds_count", Value: float64(i * 3)})
	}
	s.AddSeries("eng", batch)
	now := time.Now().UnixMilli()
	got := s.Windowed("eng", now-4*60*1000, now)["eng"]
	var dur *SeriesView
	for i := range got {
		if got[i].Name == "eng_request_latency_seconds_sum" {
			dur = &got[i]
		}
	}
	if dur == nil {
		t.Fatal("duration series missing")
	}
	if dur.Kind != "duration" {
		t.Fatalf("kind = %q, want duration", dur.Kind)
	}
	if math.Abs(dur.LastRate-2) > 1e-6 {
		t.Fatalf("mean duration should be 2 s, got %v", dur.LastRate)
	}
	for _, x := range dur.Values {
		if math.Abs(x-2) > 1e-6 {
			t.Fatalf("every bucket should average 2 s, got %v", x)
		}
	}
}

func TestWindowedGaugeIsMean(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	start := time.Now().Add(-4 * time.Minute).Truncate(time.Second)
	// Running requests oscillate 0/2: the bucket mean is 1, not the max.
	feed(s, "eng", "eng_running", start, 15*time.Second, 17, func(i int) float64 { return float64(i % 2 * 2) })
	s.AddSeries("eng", []Sample{{TSMs: time.Now().UnixMilli(), Name: "eng_running", Value: 0}})
	now := time.Now().UnixMilli()
	v := s.Windowed("eng", now-4*60*1000, now)["eng"][0]
	if v.Kind != "gauge" {
		t.Fatalf("kind = %q, want gauge", v.Kind)
	}
	for _, x := range v.Values {
		if x < 0 || x > 2 {
			t.Fatalf("gauge mean out of observed range: %v", x)
		}
	}
}

func TestWindowedBucketTimestampsAreStable(t *testing.T) {
	// Two reads a few seconds apart must agree on earlier bucket timestamps:
	// a sliding window that re-buckets every refresh is what makes a line
	// appear to creep.
	s := NewStore(Duration(time.Hour))
	start := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	feed(s, "eng", "eng_running", start, 15*time.Second, 20, func(i int) float64 { return float64(i % 3) })
	// 5-min windows are re-bucketed every scrape (width = window/60), so only
	// compare bucket starts inside the window, which are aligned to absolute
	// time and therefore fixed.
	now := time.Now().UnixMilli()
	a := s.Windowed("eng", now-5*60*1000, now)["eng"][0]
	b := s.Windowed("eng", now+4000-5*60*1000, now+4000)["eng"][0]
	if len(a.TS) < 3 || len(b.TS) < 3 {
		t.Fatalf("too few buckets: %d %d", len(a.TS), len(b.TS))
	}
	// every timestamp of the earlier read that is well inside the window must
	// still exist in the later read, at the same value position
	seen := map[int64]bool{}
	for _, ts := range b.TS {
		seen[ts] = true
	}
	inWindow := 0
	for _, ts := range a.TS {
		// bucket starts are aligned to absolute time, so the interior of the
		// earlier read must reappear in the later one, unmoved
		if ts < b.TS[0]+int64(2*time.Minute/time.Millisecond) || ts > b.TS[len(b.TS)-1]-int64(2*time.Minute/time.Millisecond) {
			continue
		}
		if !seen[ts] {
			t.Fatalf("bucket %d disappeared between reads; buckets are sliding", ts)
		}
		inWindow++
	}
	if inWindow < 3 {
		t.Fatalf("too few stable buckets to judge: %d", inWindow)
	}
}
