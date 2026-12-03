package main

import (
	_ "embed"
	"net/http"
)

// The dashboard is served straight from the binary: one HTML page plus the
// logic script it loads.
//
//go:embed dashboard.html
var dashboardBytes []byte

//go:embed dashboard.js
var dashboardJS []byte

func serveDashboardJS(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(dashboardJS)
}
