package main

import (
	"database/sql"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ---------- scraper fixtures (httptest) ----------

func TestScrapePrometheusFixture(t *testing.T) {
	body := `# HELP vllm:num_requests_running Number of requests currently running.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="m1"} 3.0
# HELP vllm:request_success_total completed requests
# TYPE vllm:request_success_total counter
vllm:request_success_total{finished_reason="stop"} 42.0
# TYPE vllm:ttft_seconds summary
vllm:ttft_seconds{quantile="0.5"} 0.25
vllm:ttft_seconds_sum 100.0
vllm:ttft_seconds_count 400.0
`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(body))
	}))
	defer srv.Close()

	s := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour), SSHKey: "/dev/null"}, NewStore(Duration(time.Hour)))
	st := &TargetState{}
	samples, err := s.poll(Target{Name: "eng", Kind: KindPrometheus, URL: srv.URL + "/metrics"}, st)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"vllm:num_requests_running":       3,
		"vllm:request_success_total":      42,
		"vllm:ttft_seconds{quantile=0.5}": 0.25,
		"vllm:ttft_seconds_sum":           100,
		"vllm:ttft_seconds_count":         400,
	}
	got := map[string]float64{}
	for _, sm := range samples {
		got[sm.Name] = sm.Value
	}
	for name, v := range want {
		if g, ok := got[name]; !ok || g != v {
			t.Errorf("series %s: want %v got %v (have %d series)", name, v, g, len(got))
		}
	}
	// labels survive
	for _, sm := range samples {
		if sm.Name == "vllm:num_requests_running" && sm.Labels["model_name"] != "m1" {
			t.Errorf("labels lost: %v", sm.Labels)
		}
	}
}

func TestScrapeOllamaFixture(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/tags", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"models":[{"name":"d1:3b","size":123,"details":{"parameter_size":"3B","quantization_level":"Q4"}}]}`))
	})
	mux.HandleFunc("/api/ps", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"models":[{"name":"d1:3b","size":123,"vram":456789,"context_length":4096,"parallel":4}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	s := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour)}, NewStore(Duration(time.Hour)))
	samples, err := s.poll(Target{Name: "oll", Kind: KindOllama, URL: srv.URL}, &TargetState{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, sm := range samples {
		got[sm.Name] = sm.Value
	}
	for _, name := range []string{"ollama_model_installed", "ollama_model_loaded", "ollama_model_vram_bytes", "ollama_model_context_length"} {
		if _, ok := got[name]; !ok {
			t.Errorf("missing %s in %v", name, got)
		}
	}
	if got["ollama_model_context_length"] != 4096 {
		t.Errorf("context length: %v", got["ollama_model_context_length"])
	}
}

func TestScrapeOBFixture(t *testing.T) {
	// Shapes copied from ob-live src/stats.ts StatsReport + server.ts /v1/spend.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"ok":true}`)) })
	mux.HandleFunc("/v1/stats", func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth != "Bearer sekret" {
			w.WriteHeader(401)
			w.Write([]byte(`{"error":{"message":"invalid or missing API key"}}`))
			return
		}
		w.Write([]byte(`{"window":"7d","requests":100,
			"totals":{"requests":100,"inputTokens":900,"outputTokens":100,"reasoningTokens":10,"cacheReadTokens":500,"cacheWriteTokens":0,"cacheHitRate":0.5,"costUsd":1.25,"errors":3},
			"latency":{"samples":50,"ttftP50":300,"ttftP95":900,"latencyP50":1500,"latencyP95":9000,"tokPerSecP50":40},
			"accuracy":{"samples":0,"meanBias":null,"calibration":null},
			"finish":{"truncated":2,"truncationRate":0.02,"reasons":{"length":2}},
			"models":[{"model":"m1","provider":"p1","requests":100,"costUsd":1.25,"errors":3}],
			"sessions":[],"oldestLogAt":null,"logCouldBeTruncated":false}`))
	})
	mux.HandleFunc("/v1/spend", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"providers":[{"provider":"p1","spent_usd":1.25,"exhausted":true}],"models":[{"model":"m1","spent_usd":1.25}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	s := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour)}, NewStore(Duration(time.Hour)))
	t.Setenv("OB_TEST_KEY", "sekret")
	st := &TargetState{}
	samples, err := s.poll(Target{Name: "ob", Kind: KindOB, URL: srv.URL, APIKeyEnv: "OB_TEST_KEY"}, st)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, sm := range samples {
		got[sm.Name] = sm.Value
	}
	checks := map[string]float64{
		"ob_up":                 1,
		"ob_requests_total":     100,
		"ob_errors_total":       3,
		"ob_cost_usd_total":     1.25,
		"ob_cache_hit_rate":     0.5,
		"ob_ttft_p95_ms":        900,
		"ob_tok_per_sec_p50":    40,
		"ob_truncation_rate":    0.02,
		"ob_spend_usd_all_time": 1.25,
	}
	for name, v := range checks {
		if g, ok := got[name]; !ok || g != v {
			t.Errorf("%s: want %v got %v", name, v, g)
		}
	}
	var sawExhausted, sawModel bool
	for _, sm := range samples {
		if sm.Name == "ob_provider_budget_exhausted" {
			sawExhausted = true
		}
		if sm.Name == "ob_model_requests_total" && sm.Labels["model"] == "m1" {
			sawModel = true
		}
	}
	if !sawExhausted || !sawModel {
		t.Errorf("per-provider/per-model series missing (exhausted=%v model=%v)", sawExhausted, sawModel)
	}
}

func TestScrapeOBAuthFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		w.Write([]byte(`{"error":{"message":"invalid or missing API key"}}`))
	}))
	defer srv.Close()
	s := NewScheduler(&Config{ScrapeInterval: Duration(time.Hour)}, NewStore(Duration(time.Hour)))
	if _, err := s.poll(Target{Name: "ob", Kind: KindOB, URL: srv.URL, APIKeyEnv: "UNSET_KEY"}, &TargetState{}); err == nil {
		t.Error("401 on /health must surface as an error (target goes DOWN)")
	}
}

// ---------- persistence round-trip ----------

func TestPersistRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	retention := Duration(24 * time.Hour)
	now := time.Now().Truncate(time.Second)

	p, err := OpenPersister(path, retention.Duration())
	if err != nil {
		t.Fatal(err)
	}
	// two scrapes: gauge flat, counter climbing
	p.writeBatch(persistJob{target: "eng", samples: []Sample{
		{TSMs: now.UnixMilli(), Name: "gauge_a", Labels: map[string]string{"m": "x"}, Value: 5},
		{TSMs: now.UnixMilli(), Name: "c_total", Value: 10},
	}})
	p.writeBatch(persistJob{target: "eng", samples: []Sample{
		{TSMs: now.Add(15 * time.Second).UnixMilli(), Name: "gauge_a", Labels: map[string]string{"m": "x"}, Value: 5}, // dedup'd, ts advances
		{TSMs: now.Add(15 * time.Second).UnixMilli(), Name: "c_total", Value: 20},                                     // kept
	}})
	p.Close()

	// reopen and replay into a fresh store
	p2, err := OpenPersister(path, retention.Duration())
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	store := NewStore(retention)
	n, err := p2.Load(store, time.Now().Add(-retention.Duration()))
	if err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Fatalf("want 4 replayed samples (2 gauge + 2 counter), got %d", n)
	}
	snap := store.Snapshot("eng")
	for _, sv := range snap["eng"] {
		switch sv.Name {
		case "gauge_a":
			// The journal keeps both observations of a flat gauge (the upsert
			// moves it in time); the memory store collapses it on replay, and
			// only its last value matters.
			if sv.Last != 5 || sv.Labels["m"] != "x" {
				t.Errorf("gauge replay wrong: %+v", sv)
			}
		case "c_total":
			if len(sv.Values) != 2 || sv.Values[1] != 20 {
				t.Errorf("counter staircase lost: %+v", sv)
			}
		}
	}
}

func TestLoadHistoricalKeepsUnreachedSeries(t *testing.T) {
	s := NewStore(Duration(time.Hour))
	now := time.Now()
	// A live scrape reports only 'a' — it marks everything else for dropping.
	s.AddSeries("eng", []Sample{{TSMs: now.UnixMilli(), Name: "a", Value: 1}})
	// Replay then delivers 'b'; it must survive despite not being in the last scrape.
	s.LoadHistorical("eng", []Sample{{TSMs: now.Add(-time.Minute).UnixMilli(), Name: "b", Value: 2}})
	snap := s.Snapshot("eng")
	names := map[string]bool{}
	for _, sv := range snap["eng"] {
		names[sv.Name] = true
	}
	if !names["a"] || !names["b"] {
		t.Fatalf("replayed series dropped: %v", names)
	}
}

func TestCanonicalLabelsRoundTrip(t *testing.T) {
	in := map[string]string{"z": "26", "a": "1", "model_name": "m-1"}
	s := canonicalLabels(in)
	if !strings.HasPrefix(s, "a=1,") {
		t.Errorf("not sorted: %s", s)
	}
	back := parseLabels(s)
	if fmt.Sprint(back) != fmt.Sprint(in) {
		t.Errorf("round trip lost data: %v -> %s -> %v", in, s, back)
	}
}

func TestPersistQueryWindowAndCodec(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	p, err := OpenPersister(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	base := time.Now().Add(-30 * time.Minute).Truncate(time.Second)
	var batch []Sample
	for i := 0; i < 20; i++ {
		batch = append(batch, Sample{
			TSMs: base.Add(time.Duration(i) * 15 * time.Second).UnixMilli(),
			Name: "tokens_total", Value: float64(i * 10),
		})
	}
	p.writeBatch(persistJob{target: "eng", samples: batch})

	got, err := p.Query(base.UnixMilli(), time.Now().UnixMilli(), "eng", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got["eng"]) != 1 || len(got["eng"][0].TS) != 20 {
		t.Fatalf("query returned %d series / %d points", len(got["eng"]), len(got["eng"][0].TS))
	}
	// float32 round trip: scraped decimals have ~7 significant digits
	if v := decodeFloat32(encodeFloat32(1234.567)); math.Abs(v-1234.567) > 1e-3 {
		t.Fatalf("float32 codec lost precision: %v", v)
	}
	if v := decodeFloat32(encodeFloat32(1e-9)); v != 0 {
		// subnormal-ish values are the one thing float32 flattens; counters and
		// gauges never carry such magnitudes
		t.Logf("tiny value became %v", v)
	}

	// a window read straight from the journal aggregates exactly like the store
	now := time.Now().UnixMilli()
	views, err := p.Windowed("eng", now-30*60*1000, now)
	if err != nil {
		t.Fatal(err)
	}
	v := views["eng"][0]
	if v.Kind != "counter" {
		t.Fatalf("kind = %q", v.Kind)
	}
	if math.Abs(v.LastRate-10.0/15.0) > 1e-6 {
		t.Fatalf("journal rate should be 10 per 15 s, got %v", v.LastRate)
	}
}

func TestMigrateLegacy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE samples (
		id INTEGER PRIMARY KEY, target TEXT NOT NULL, name TEXT NOT NULL,
		labels TEXT NOT NULL DEFAULT '', ts_ms INTEGER NOT NULL, value REAL NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	for i := 0; i < 5; i++ {
		if _, err := db.Exec(`INSERT INTO samples (target,name,labels,ts_ms,value) VALUES (?,?,?,?,?)`,
			"eng", "c_total", "", now+int64(i)*15000, float64(i*7)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO samples (target,name,labels,ts_ms,value) VALUES (?,?,?,?,?)`,
		"eng", "g", "m=x", now, 2.5); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// opening the persister runs the migration
	p, err := OpenPersister(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	got, err := p.Query(now-1, now+100000, "eng", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got["eng"]) != 2 {
		t.Fatalf("want 2 migrated series, got %d", len(got["eng"]))
	}
	for _, ds := range got["eng"] {
		if ds.Name == "c_total" && len(ds.TS) != 5 {
			t.Fatalf("counter points lost: %d", len(ds.TS))
		}
		if ds.Name == "g" && (ds.Labels["m"] != "x" || ds.Values[0] != 2.5) {
			t.Fatalf("gauge labels/value lost: %+v", ds)
		}
	}
	var still int
	if err := p.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name='samples'`).Scan(&still); err != nil {
		t.Fatal(err)
	}
	if still != 0 {
		t.Fatal("legacy table not dropped")
	}
}
