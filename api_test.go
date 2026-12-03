package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// ---------- HTTP surface: what the browser actually consumes ----------

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s := NewStore(Duration(time.Hour))
	now := time.Now()
	base := now.Add(-20 * time.Minute).Truncate(time.Second)
	// a counter (two series by label) and a duration histogram pair
	var batch []Sample
	for i := 0; i < 41; i++ {
		ts := base.Add(time.Duration(i) * 30 * time.Second).UnixMilli()
		batch = append(batch,
			Sample{TSMs: ts, Name: "ob_requests_total", Value: float64(i * 3)},
			Sample{TSMs: ts, Name: "ob_requests_total", Labels: map[string]string{"model": "m1"}, Value: float64(i)},
			Sample{TSMs: ts, Name: "ob_latency_seconds_sum", Value: float64(i * 2)},
			Sample{TSMs: ts, Name: "ob_latency_seconds_count", Value: float64(i)},
			Sample{TSMs: ts, Name: "ob_up", Value: 1},
		)
	}
	s.AddSeries("ob", batch)
	s.SetState(&TargetState{Name: "ob", Kind: "ob", Up: true, DurationMs: 12, Series: 4})
	s.SetState(&TargetState{Name: "dead", Kind: "prometheus", Up: false, DurationMs: 5,
		Error: `Get "http://127.0.0.1:1/metrics": connection refused`})
	return s
}

func TestStateHandlerRangeAndTarget(t *testing.T) {
	store := newTestStore(t)
	sched := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour)}, store)
	srv := httptest.NewServer(sched.HandleState(store, nil))
	defer srv.Close()

	// range: every counter must arrive as a rate, not a total
	resp, err := http.Get(srv.URL + "?range=1h")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type %q", ct)
	}
	var out struct {
		Targets []*TargetState          `json:"targets"`
		Series  map[string][]SeriesView `json:"series"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out.Targets) != 2 {
		t.Fatalf("want 2 targets, got %d", len(out.Targets))
	}
	views := out.Series["ob"]
	var req, lat *SeriesView
	for i := range views {
		switch views[i].Name {
		case "ob_requests_total":
			if views[i].Labels["model"] == "" {
				req = &views[i]
			}
		case "ob_latency_seconds_sum":
			lat = &views[i]
		}
	}
	if req == nil || lat == nil {
		t.Fatalf("series missing from the feed: %d views", len(views))
	}
	// 3 requests per 30 s = 0.1/s
	if req.Kind != "counter" || req.LastRate < 0.099 || req.LastRate > 0.101 {
		t.Fatalf("counter should be ~0.1/s, got kind=%q rate=%v", req.Kind, req.LastRate)
	}
	if req.Last < 100 { // the raw total is kept for /metrics, not shown
		t.Fatalf("raw last should stay the running total, got %v", req.Last)
	}
	// 2 s per request: (i*2)/i at every point, whatever the bucket width
	if lat.Kind != "duration" || lat.LastRate < 1.99 || lat.LastRate > 2.01 {
		t.Fatalf("duration should average 2 s, got kind=%q rate=%v", lat.Kind, lat.LastRate)
	}
	for _, v := range views {
		if len(v.Values) > windowBuckets+5 {
			t.Fatalf("%s returned %d buckets, want <= %d", v.Name, len(v.Values), windowBuckets)
		}
	}

	// ?target narrows the feed to one engine
	resp2, err := http.Get(srv.URL + "?range=1h&target=ob")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var one struct {
		Series map[string][]SeriesView `json:"series"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&one); err != nil {
		t.Fatal(err)
	}
	if len(one.Series) != 1 || len(one.Series["ob"]) == 0 {
		t.Fatalf("target filter returned %d engines", len(one.Series))
	}

	// a bad range must not 500: it falls back to the full snapshot
	resp3, err := http.Get(srv.URL + "?range=banana")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != 200 {
		t.Fatalf("bad range: status %d", resp3.StatusCode)
	}
}

func TestStateHandlerDiskWindow(t *testing.T) {
	// A range older than the replay window must be answered from the journal,
	// aggregated the same way (never raw rows).
	dir := t.TempDir()
	p, err := OpenPersister(dir+"/j.db", 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	old := time.Now().Add(-40 * time.Hour).Truncate(time.Minute)
	var batch []Sample
	for i := 0; i < 60; i++ {
		// 60 requests per minute, one sample a minute
		batch = append(batch, Sample{TSMs: old.Add(time.Duration(i) * time.Minute).UnixMilli(),
			Name: "eng_total", Value: float64(i * 60)})
	}
	p.writeBatch(persistJob{target: "eng", samples: batch})
	p.Load(NewStore(Duration(time.Hour)), time.Now().Add(-2*time.Hour))

	store := newTestStore(t)
	sched := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour)}, store)
	srv := httptest.NewServer(sched.HandleState(store, p))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "?range=48h&target=eng")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Series map[string][]SeriesView `json:"series"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	views := out.Series["eng"]
	if len(views) != 1 {
		t.Fatalf("want the journal series, got %d", len(views))
	}
	// 1 request per second at the end of the history
	if views[0].LastRate < 0.99 || views[0].LastRate > 1.01 {
		t.Fatalf("journal rate should be 1/s, got %v", views[0].LastRate)
	}
}

func TestMetricsHandlerExportsScrapedValues(t *testing.T) {
	store := newTestStore(t)
	rec := httptest.NewRecorder()
	HandleMetrics(store)(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"llmwatch_target_up{target=\"ob\"} 1",
		"llmwatch_target_up{target=\"dead\"} 0",
		"llmwatch_scrape_duration_seconds{target=\"ob\"} 0.012",
		"ob_requests_total{target=\"ob\"} 120",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q\n%s", want, firstLines(body, 40))
		}
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("content-type %q", ct)
	}
}

func TestDashboardAssetsAreServed(t *testing.T) {
	// The page must load its logic from /dashboard.js: a page that inlines the
	// script cannot be unit-tested, and a missing asset leaves a blank page.
	if !strings.Contains(string(dashboardBytes), `<script src="/dashboard.js"></script>`) {
		t.Fatal("dashboard.html does not load /dashboard.js")
	}
	if len(dashboardJS) < 1000 {
		t.Fatal("dashboard.js embedded empty")
	}
	if strings.Contains(string(dashboardBytes), "'use strict';\nconst REFRESH_MS") {
		t.Fatal("dashboard.html still inlines the logic script")
	}
	rec := httptest.NewRecorder()
	serveDashboardJS(rec, httptest.NewRequest("GET", "/dashboard.js", nil))
	if rec.Code != 200 || !strings.Contains(rec.Header().Get("Content-Type"), "javascript") {
		t.Fatalf("dashboard.js: code %d type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
}

func TestDashboardJSTestsPresent(t *testing.T) {
	// CI-by-convention: go test runs the JS suite too, so a formatting or
	// grouping regression fails the same command as a Go regression.
	if _, err := os.Stat("dashboard.test.js"); err != nil {
		t.Skip("node not available or test file missing")
	}
	if os.Getenv("LLMWATCH_SKIP_JS") == "1" {
		t.Skip("LLMWATCH_SKIP_JS=1")
	}
	out := runNodeTest(t)
	if !strings.Contains(out, "ok ") {
		t.Fatalf("dashboard.test.js failed:\n%s", out)
	}
}

func firstLines(s string, n int) string {
	lines := strings.SplitN(s, "\n", n+1)
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}

func runNodeTest(t *testing.T) string {
	t.Helper()
	cmd := exec.Command("node", "dashboard.test.js")
	cmd.Dir = "."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node dashboard.test.js: %v\n%s", err, out)
	}
	return string(out)
}
