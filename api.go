package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"
)

// HandleState serves the dashboard's single JSON feed: last scrape state per
// target plus every series' history.
func (s *Scheduler) HandleState(store *Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		// ?range=1h / 24h / 7d / 30d limits the payload (the store keeps the
		// full retention; a 30-day window is tens of millions of points and
		// would freeze both the encoder and the browser). No range = all.
		now := time.Now().UnixMilli()
		if os.Getenv("LLMWATCH_DEBUG_API") == "1" {
			log.Printf("api: state %q range=%q", r.URL.Path, r.URL.Query().Get("range"))
		}
		var series map[string][]SeriesView
		if q := r.URL.Query().Get("range"); q != "" {
			if d, err := time.ParseDuration(q); err == nil && d > 0 {
				series = store.Windowed("", now-d.Milliseconds(), now)
			}
		}
		if series == nil {
			series = store.Snapshot("")
		}
		// ?target=one-target narrows the feed so a phone fetches only the
		// expanded sections instead of every engine's history every refresh.
		if q := r.URL.Query().Get("target"); q != "" {
			filtered := map[string][]SeriesView{}
			if v, ok := series[q]; ok {
				filtered[q] = v
			}
			series = filtered
		}
		resp := struct {
			Targets []*TargetState          `json:"targets"`
			Series  map[string][]SeriesView `json:"series"`
		}{Targets: store.States(), Series: series}
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(resp)
	}
}
