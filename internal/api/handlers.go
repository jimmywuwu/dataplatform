package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

type Server struct {
	Store *Store
	Files ObjectStore // nil when object storage is not configured
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, ErrConflict):
		code = http.StatusConflict
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) Routes(mux *http.ServeMux) {
	s.filesRoutes(mux)
	mux.HandleFunc("GET /api/v1/jobs", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.Store.ListJobs()) })
	mux.HandleFunc("POST /api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		var j Job
		if err := json.NewDecoder(r.Body).Decode(&j); err != nil || strings.TrimSpace(j.Name) == "" {
			writeJSON(w, 400, map[string]string{"error": "name is required"})
			return
		}
		switch j.Type {
		case "spark-batch", "flink-streaming", "flink-batch":
		default:
			writeJSON(w, 400, map[string]string{"error": "type must be spark-batch, flink-streaming or flink-batch"})
			return
		}
		writeJSON(w, 201, s.Store.CreateJob(j))
	})
	mux.HandleFunc("GET /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		j, err := s.Store.GetJob(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, j)
	})
	mux.HandleFunc("POST /api/v1/jobs/{id}/instances", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Trigger string `json:"trigger"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		i, err := s.Store.Submit(r.PathValue("id"), body.Trigger)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 201, i)
	})
	mux.HandleFunc("GET /api/v1/instances", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		writeJSON(w, 200, s.Store.ListInstances(q.Get("engine"), q.Get("state"), q.Get("jobId")))
	})
	mux.HandleFunc("GET /api/v1/instances/{id}", func(w http.ResponseWriter, r *http.Request) {
		i, ev, err := s.Store.GetInstance(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"instance": i, "events": ev})
	})
	act := func(f func(string) (Instance, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			i, err := f(r.PathValue("id"))
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, 200, i)
		}
	}
	mux.HandleFunc("POST /api/v1/instances/{id}/stop", act(s.Store.Stop))
	mux.HandleFunc("POST /api/v1/instances/{id}/restart", act(s.Store.Restart))
	mux.HandleFunc("POST /api/v1/instances/{id}/savepoint", act(s.Store.Savepoint))
	mux.HandleFunc("GET /api/v1/queues", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.Store.Queues()) })
	mux.HandleFunc("GET /api/v1/catalog/tables", func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		writeJSON(w, 200, []Table{
			{Schema: "warehouse", Name: "events_raw", Format: "iceberg", Rows: 482_913_220, SizeBytes: 38_400_000_000, UpdatedAt: now.Add(-time.Minute)},
			{Schema: "warehouse", Name: "orders", Format: "iceberg", Rows: 12_840_551, SizeBytes: 2_100_000_000, UpdatedAt: now.Add(-7 * time.Hour)},
			{Schema: "warehouse", Name: "orders_daily", Format: "iceberg", Rows: 1_240, SizeBytes: 480_000, UpdatedAt: now.Add(-7 * time.Hour)},
			{Schema: "warehouse", Name: "users", Format: "iceberg", Rows: 903_114, SizeBytes: 150_000_000, UpdatedAt: now.Add(-26 * time.Hour)},
		})
	})
	mux.HandleFunc("POST /api/v1/sql/query", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			SQL string `json:"sql"`
		}
		if json.NewDecoder(r.Body).Decode(&b) != nil || strings.TrimSpace(b.SQL) == "" {
			writeJSON(w, 400, map[string]string{"error": "sql is required"})
			return
		}
		// Stub: Trino is not wired yet. Clearly marked via engine="stub".
		writeJSON(w, 200, QueryResult{Engine: "stub", Columns: []string{"order_date", "orders", "revenue"}, ElapsedMs: 5,
			Rows: [][]string{{"2026-12-19", "1842", "76,430.20"}, {"2026-12-18", "1911", "79,812.55"}, {"2026-12-17", "1790", "74,105.10"}}})
	})
}
