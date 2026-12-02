package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sort"
	"time"
)

// HandleState serves the dashboard's single JSON feed: last scrape state per
// target plus every series' history.
func (s *Scheduler) HandleState(store *Store, persister *Persister) http.HandlerFunc {
	// The memory store holds only the replay window (history_since); a range
	// reaching further back is answered from the journal instead of loading
	// the rows into RAM.
	memFrom := int64(0)
	if persister != nil {
		memFrom = persister.ReplaySince().UnixMilli()
	}
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		// ?range=1h / 24h / 7d / 30d limits the payload (the store keeps the
		// full retention; a 30-day window at 15 s is tens of millions of points
		// and would freeze both the encoder and the browser). No range = all.
		now := time.Now().UnixMilli()
		if os.Getenv("LLMWATCH_DEBUG_API") == "1" {
			log.Printf("api: state %q range=%q", r.URL.Path, r.URL.Query().Get("range"))
		}
		var series map[string][]SeriesView
		if q := r.URL.Query().Get("range"); q != "" {
			if d, err := time.ParseDuration(q); err == nil && d > 0 {
				started := time.Now()
				from := now - d.Milliseconds()
				mode := "mem"
				if persister != nil && from < memFrom && memFrom < now {
					// Straddles history_since: the journal answers the part the
					// memory store no longer holds, memory answers the rest.
					disk, err := persister.Windowed("", from, memFrom)
					if err != nil {
						log.Printf("api: journal window: %v", err)
					} else {
						series = mergeViews(disk, store.Windowed("", memFrom, now))
						mode = "split"
					}
				} else if persister != nil && now <= memFrom {
					mode = "disk"
					if disk, err := persister.Windowed("", from, now); err != nil {
						log.Printf("api: journal window: %v", err)
					} else {
						series = disk
					}
				}
				if series == nil {
					series = store.Windowed("", from, now)
				}
				if os.Getenv("LLMWATCH_DEBUG_API") == "1" {
					log.Printf("api: range=%s from=%s mode=%s took=%s", q, time.UnixMilli(from).Format(time.RFC3339), mode, time.Since(started))
				}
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

// mergeViews concatenates the disk half and the memory half of one series
// (disk first, both already in bucket order) and re-derives the headline value
// from whichever half is newest. Used when a window straddles history_since.
func mergeViews(a, b map[string][]SeriesView) map[string][]SeriesView {
	out := map[string][]SeriesView{}
	for _, m := range []map[string][]SeriesView{a, b} {
		for tgt, list := range m {
			for _, v := range list {
				existing := -1
				for i := range out[tgt] {
					if out[tgt][i].Name == v.Name && sameLabels(out[tgt][i].Labels, v.Labels) {
						existing = i
					}
				}
				if existing < 0 {
					out[tgt] = append(out[tgt], v)
					continue
				}
				cur := &out[tgt][existing]
				cur.TS = append(cur.TS, v.TS...)
				cur.Values = append(cur.Values, v.Values...)
				cur.Last, cur.LastTS = v.Last, v.LastTS
				cur.Kind, cur.LastRate, cur.PerSec = v.Kind, v.LastRate, v.PerSec
			}
		}
	}
	for _, list := range out {
		sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	}
	return out
}

func sameLabels(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
