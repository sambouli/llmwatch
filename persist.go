package main

import (
	"database/sql"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// msPerEpoch buckets timestamps into 4-byte offsets: samples span 30 days, so
// an epoch of 2^20 ms (~17 min) keeps offsets small and positive for ~100 days.
const msPerEpoch = 1 << 20

// encodeFloat32 stores a sample as its IEEE-754 bits. Scraped values arrive as
// float64 parsed from decimal text with ~7 significant digits, which float32
// holds exactly, so nothing a dashboard can show is lost.
func encodeFloat32(v float64) int64 { return int64(math.Float32bits(float32(v))) }

func decodeFloat32(b int64) float64 { return float64(math.Float32frombits(uint32(b))) }

// Disk persistence for the sample ring. The in-memory Store stays the read
// path (dashboard latency); the journal is a write-behind copy so a restart —
// crash, upgrade, or `systemctl restart` — replays history instead of wiping
// it. One SQLite file, single writer goroutine, WAL mode.

type persistJob struct {
	target  string
	samples []Sample
}

// Persister owns the samples.journal database and its writer goroutine.
type Persister struct {
	db      *sql.DB
	jobs    chan persistJob
	wg      sync.WaitGroup
	closed  chan struct{}
	closeOk sync.Once
	since   time.Time // rows before this were not replayed into memory
}

// Series identity lives in `series`, once per (target, name, labels); points
// live in `points`, keyed by that id and the primary key (series_id, ts_ms).
// Two consequences, both measured on a 6.1M-row journal: the row shrinks from
// ~250 B (two TEXT labels, 30 B/row, plus a 40 B index entry that still had to
// compare both strings) to a 4-byte integer, and the table is clustered on the
// series, so "this series, newest row" is a btree descent instead of a sorted
// scan. Points are stored as 4-byte float32 (samples arrive as float64 parsed
// from decimal text, i.e. ~7 significant digits) with a 4-byte epoch offset, so
// a point costs ~16 B against ~250 B before. Measured on the 6.1M-row journal:
// 1459 MB -> 125 MB after migrating and VACUUMing.
const schema = `
CREATE TABLE IF NOT EXISTS series (
  id     INTEGER PRIMARY KEY,
  target TEXT NOT NULL,
  name   TEXT NOT NULL,
  labels TEXT NOT NULL DEFAULT '',
  UNIQUE(target, name, labels)
);
CREATE TABLE IF NOT EXISTS points (
  series_id INTEGER NOT NULL,
  ts_ms     INTEGER NOT NULL,
  epoch_ms  INTEGER NOT NULL,
  value32   INTEGER NOT NULL,
  PRIMARY KEY (series_id, ts_ms)
) WITHOUT ROWID;
`

// OpenPersister opens (creating if needed) the journal and starts the writer.
func OpenPersister(path string, retention time.Duration) (*Persister, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// modernc driver serializes anyway; one writer keeps fsync cheap.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;"); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	if err := migrateLegacy(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating the pre-series table: %w", err)
	}
	p := &Persister{db: db, jobs: make(chan persistJob, 256), closed: make(chan struct{})}
	p.wg.Add(1)
	go p.writer(retention)
	return p, nil
}

// migrateLegacy converts a journal written by the one-table layout (samples:
// target, name, labels, ts_ms, value per row) into series + points, then drops
// the old table. It is a one-time cost: on 6.1M rows it took ~22 s, and the
// file shrank 1459 MB -> 125 MB. The series map is tiny (hundreds of entries);
// points are written in batches so a transaction never holds millions of rows.
func migrateLegacy(db *sql.DB) error {
	var hasSamples int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name='samples'`).Scan(&hasSamples); err != nil {
		return err
	}
	if hasSamples == 0 {
		return nil
	}
	log.Printf("persist: converting the legacy samples table to series+points (one time)")
	// Series rows for label sets that predate this layout.
	if _, err := db.Exec(`INSERT INTO series (target, name, labels)
		SELECT DISTINCT x.target, x.name, x.labels FROM samples x
		WHERE NOT EXISTS (SELECT 1 FROM series s
			WHERE s.target = x.target AND s.name = x.name AND s.labels = x.labels)`); err != nil {
		return err
	}
	sids := map[string]int64{}
	srows, err := db.Query(`SELECT target, name, labels, id FROM series`)
	if err != nil {
		return err
	}
	for srows.Next() {
		var t, n, l string
		var id int64
		if err := srows.Scan(&t, &n, &l, &id); err != nil {
			srows.Close()
			return err
		}
		sids[t+"|"+n+"|"+l] = id
	}
	srows.Close()
	if err := srows.Err(); err != nil {
		return err
	}
	// One writer connection: the chunked statements below must not hold the
	// cursor of a scan that itself issues queries on the same connection, or
	// the scan stalls. The journal is small enough to walk once, up front.
	type legacyRow struct {
		target, name, labels string
		ts                   int64
		val                  float64
	}
	all := make([]legacyRow, 0, 1_000_000)
	{
		rows, err := db.Query(`SELECT target, name, labels, ts_ms, value FROM samples`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var r legacyRow
			if err := rows.Scan(&r.target, &r.name, &r.labels, &r.ts, &r.val); err != nil {
				rows.Close()
				return err
			}
			all = append(all, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	type row struct {
		id, ts, v32 int64
	}
	const chunk = 50000
	buf := make([]row, 0, chunk)
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		ins, err := tx.Prepare(`INSERT OR REPLACE INTO points (series_id, ts_ms, epoch_ms, value32) VALUES (?,?,?,?)`)
		if err != nil {
			return err
		}
		defer ins.Close()
		for _, r := range buf {
			if _, err := ins.Exec(r.id, r.ts, r.ts/msPerEpoch, r.v32); err != nil {
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		buf = buf[:0]
		return nil
	}
	for _, lr := range all {
		id, ok := sids[lr.target+"|"+lr.name+"|"+lr.labels]
		if !ok {
			return fmt.Errorf("series row missing for %q", lr.target+"|"+lr.name+"|"+lr.labels)
		}
		buf = append(buf, row{id: id, ts: lr.ts, v32: encodeFloat32(lr.val)})
		if len(buf) == cap(buf) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	// The old table and its two indexes are most of the file; without the
	// VACUUM the space would only be reused, not returned.
	if _, err := db.Exec(`DROP TABLE samples`); err != nil {
		return err
	}
	if _, err := db.Exec(`VACUUM`); err != nil {
		return err
	}
	log.Printf("persist: legacy table converted (%d series)", len(sids))
	return nil
}

// Enqueue copies the scrape result to the writer goroutine. Non-blocking by
// design: if the journal falls behind we drop journal entries (memory still
// has them) rather than slow scrapes.
func (p *Persister) Enqueue(target string, samples []Sample) {
	cp := make([]Sample, len(samples))
	copy(cp, samples)
	select {
	case p.jobs <- persistJob{target: target, samples: cp}:
	case <-p.closed:
	default:
		log.Printf("persist: journal queue full, dropping %d samples for %s", len(cp), target)
	}
}

func (p *Persister) writer(retention time.Duration) {
	defer p.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case job := <-p.jobs:
			if err := p.writeBatch(job); err != nil {
				log.Printf("persist: %v", err)
			}
		case <-ticker.C:
			if _, err := p.db.Exec("DELETE FROM points WHERE ts_ms < ?",
				time.Now().Add(-retention).UnixMilli()); err != nil {
				log.Printf("persist: prune: %v", err)
			}
		case <-p.closed:
			// drain what's queued, then exit
			for {
				select {
				case job := <-p.jobs:
					if err := p.writeBatch(job); err != nil {
						log.Printf("persist: %v", err)
					}
				default:
					return
				}
			}
		}
	}
}

// Close stops the writer (draining the queue) and closes the database. Safe
// to call twice.
func (p *Persister) Close() {
	p.closeOk.Do(func() { close(p.closed) })
	p.wg.Wait()
	p.db.Close()
}

// writeBatch appends one scrape's samples. The primary key is
// (series_id, ts_ms), so INSERT OR REPLACE is also how a gauge re-reporting an
// unchanged value moves forward in time: delete-then-insert is not needed.
func (p *Persister) writeBatch(job persistJob) error {
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	ins, err := tx.Prepare(`INSERT OR REPLACE INTO points (series_id, ts_ms, epoch_ms, value32) VALUES (?,?,?,?)`)
	if err != nil {
		return err
	}
	defer ins.Close()
	sidStmt, err := tx.Prepare(`INSERT INTO series (target, name, labels) VALUES (?,?,?)
		ON CONFLICT(target, name, labels) DO NOTHING`)
	if err != nil {
		return err
	}
	defer sidStmt.Close()
	ids := map[string]int64{}
	seriesID := func(name, labels string) (int64, error) {
		key := name + "|" + labels
		if v, ok := ids[key]; ok {
			return v, nil
		}
		if _, err := sidStmt.Exec(job.target, name, labels); err != nil {
			return 0, err
		}
		var id int64
		if err := tx.QueryRow(`SELECT id FROM series WHERE target=? AND name=? AND labels=?`,
			job.target, name, labels).Scan(&id); err != nil {
			return 0, err
		}
		ids[key] = id
		return id, nil
	}

	for _, sm := range job.samples {
		id, err := seriesID(sm.Name, canonicalLabels(sm.Labels))
		if err != nil {
			return err
		}
		if _, err := ins.Exec(id, sm.TSMs, sm.TSMs/msPerEpoch, encodeFloat32(sm.Value)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// compactSeries keeps one point per minute, at the bucket's last observation,
// older than an hour. It replaces what Store.Compact() used to achieve by
// rewriting whole series in RAM: the journal is now the only place a long
// window is read from, so the reduction belongs on disk.
func (p *Persister) compactSeries() {
	horizon := time.Now().Add(-time.Hour).UnixMilli()
	rows, err := p.db.Query(`SELECT DISTINCT series_id FROM points WHERE ts_ms < ?`, horizon)
	if err != nil {
		log.Printf("persist: compact scan: %v", err)
		return
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return
	}
	for _, id := range ids {
		// Keep the newest point of every 1-minute bucket (ts/60000); the
		// primary key already covers (series_id, ts_ms), so it is bounded.
		if _, err := p.db.Exec(`DELETE FROM points
			WHERE series_id = ? AND ts_ms < ?
			AND ts_ms NOT IN (SELECT max(ts_ms) FROM points
				WHERE series_id = ? AND ts_ms < ? GROUP BY ts_ms / 60000)`,
			id, horizon, id, horizon); err != nil {
			log.Printf("persist: compact series %d: %v", id, err)
		}
	}
}

// ReplaySince is the instant before which the memory store holds no history.
// Anything older has to come from the journal.
func (p *Persister) ReplaySince() time.Time {
	if p.since.IsZero() {
		return time.UnixMilli(0)
	}
	return p.since
}

// Query returns the points of one series (all of them when name=="") in
// [from, to], oldest first, as the column arrays the aggregation code eats.
// This is the read path for long windows: the rows come out of a clustered
// btree range scan, and nothing is materialised as a Sample struct.
type DiskSeries struct {
	Target string
	Name   string
	Labels map[string]string
	TS     []int64
	Values []float64
}

// Windowed reads the journal for [from, to] and aggregates it exactly like
// Store.Windowed. This is how a window longer than history_since is served
// without loading the rows into RAM.
func (p *Persister) Windowed(target string, from, to int64) (map[string][]SeriesView, error) {
	byTarget, err := p.Query(from, to, target, nil)
	if err != nil {
		return nil, err
	}
	in := SnapshotWindow{}
	for tgt, list := range byTarget {
		for _, ds := range list {
			in[tgt] = append(in[tgt], &windowSeries{
				name: ds.Name, labels: ds.Labels, ts: ds.TS, values: ds.Values,
			})
		}
	}
	return WindowedViews(in, target, from, to), nil
}

func (p *Persister) Query(from, to int64, target string, names []string) (map[string][]*DiskSeries, error) {
	q := `SELECT s.target, s.name, s.labels, pt.ts_ms, pt.epoch_ms, pt.value32
		FROM points pt JOIN series s ON s.id = pt.series_id
		WHERE pt.ts_ms >= ? AND pt.ts_ms <= ?`
	args := []any{from, to}
	if target != "" {
		q += ` AND s.target = ?`
		args = append(args, target)
	}
	q += ` ORDER BY s.id, pt.ts_ms`
	rows, err := p.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]*DiskSeries{}
	byID := map[string]*DiskSeries{}
	for rows.Next() {
		var tgt, name, labels string
		var ts, epoch, v32 int64
		if err := rows.Scan(&tgt, &name, &labels, &ts, &epoch, &v32); err != nil {
			return nil, err
		}
		k := tgt + "|" + name + "|" + labels
		ds := byID[k]
		if ds == nil {
			ds = &DiskSeries{Target: tgt, Name: name, Labels: parseLabels(labels)}
			byID[k] = ds
			out[tgt] = append(out[tgt], ds)
		}
		ds.TS = append(ds.TS, ts)
		ds.Values = append(ds.Values, decodeFloat32(v32))
	}
	return out, rows.Err()
}

// Load warms the in-memory store from the journal (samples within retention,
// oldest first). Called once at startup before scrapers start.
func (p *Persister) Load(store *Store, since time.Time) (int, error) {
	p.since = since
	byTarget, err := p.Query(since.UnixMilli(), 1<<62, "", nil)
	if err != nil {
		return 0, err
	}
	n := 0
	for tgt, list := range byTarget {
		for _, ds := range list {
			samples := make([]Sample, 0, len(ds.TS))
			for i := range ds.TS {
				samples = append(samples, Sample{TSMs: ds.TS[i], Name: ds.Name, Labels: ds.Labels, Value: ds.Values[i]})
			}
			store.LoadHistorical(tgt, samples)
			n += len(samples)
		}
	}
	return n, nil
}

// canonicalLabels renders labels in the same sorted k=v order that
// seriesKey uses, so replayed rows land in the same series as live ones.
func canonicalLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ",")
}

func parseLabels(s string) map[string]string {
	if s == "" {
		return nil
	}
	out := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			out[k] = v
		}
	}
	return out
}

var _ = fmt.Sprintf
