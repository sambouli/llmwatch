// Package main implements llmwatch: a tiny pull-based monitor for the LLM
// stack (vLLM/sglang on the Spark, Ollama, OpenBrouter). It scrapes Prometheus
// endpoints where they exist, polls JSON admin APIs where they don't, keeps a
// short in-memory ring of samples, and serves a self-contained dashboard plus
// its own /metrics re-export over HTTP.
package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"time"
)

// debugMem prints heap size and series counts periodically when
// LLMWATCH_DEBUG_MEM=1 (diagnostic only; no cost when unset).
func debugMem(store *Store) {
	if os.Getenv("LLMWATCH_DEBUG_MEM") != "1" {
		return
	}
	go func() {
		for range time.Tick(10 * time.Second) {
			store.mu.RLock()
			nSeries, nPoints := len(store.series), 0
			for _, sr := range store.series {
				nPoints += len(sr.ts)
			}
			store.mu.RUnlock()
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			log.Printf("mem: series=%d points=%d heap=%dMB sys=%dMB", nSeries, nPoints,
				ms.HeapAlloc>>20, ms.Sys>>20)
		}
	}()
}

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()

	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("llmwatch: config: %v", err)
	}

	store := NewStore(cfg.Retention)
	debugMem(store)

	// Disk journal: replay history into memory, then keep writing through.
	// A broken journal must never stop monitoring — degrade to memory-only.
	var persister *Persister
	if p, err := OpenPersister(cfg.DB, cfg.Retention.Duration()); err != nil {
		log.Printf("llmwatch: persistence disabled (%v)", err)
	} else {
		persister = p
		defer p.Close()
		since := cfg.HistorySince
		if since.IsZero() {
			since = time.Now().Add(-cfg.Retention.Duration())
		}
		if n, err := p.Load(store, since); err != nil {
			log.Printf("llmwatch: journal replay partial (%v), %d samples loaded", err, n)
		} else {
			log.Printf("llmwatch: replayed %d samples from %s", n, cfg.DB)
		}
	}
	// Re-bucket the journal once at startup, then hourly: keep every 15 s
	// point for the last hour, one per minute older than that. The journal,
	// not RAM, is now where long windows are read from, so the reduction
	// belongs there.
	if persister != nil {
		persister.compactSeries()
	}
	// The replay allocated a Sample per row; give that garbage back to the OS
	// now instead of waiting for the scavenger, otherwise RSS sits at the peak
	// forever and looks like a leak.
	debug.FreeOSMemory()
	go func() {
		for range time.Tick(30 * time.Minute) {
			store.Compact()
			if persister != nil {
				persister.compactSeries()
			}
		}
	}()

	scheduler := NewScheduler(cfg, store)
	scheduler.SetPersister(persister)
	scheduler.Start()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboardBytes)
	})
	mux.HandleFunc("/dashboard.js", serveDashboardJS)
	mux.HandleFunc("/api/state", scheduler.HandleState(store, persister))
	mux.HandleFunc("/metrics", HandleMetrics(store))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("llmwatch listening on %s (%d targets, retention %s)", cfg.Listen, len(cfg.Targets), cfg.Retention)
	if err := srv.ListenAndServe(); err != nil {
		log.Println("llmwatch:", err)
		os.Exit(1)
	}
}
