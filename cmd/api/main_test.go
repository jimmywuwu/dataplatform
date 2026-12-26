package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestHealthz(t *testing.T) {
	rec := httptest.NewRecorder()
	h, _ := newHandler(t.Context())
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}
}

func TestServesConsole(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("console"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEB_DIR", dir)
	t.Setenv("STATE_FILE", filepath.Join(dir, "state.json"))
	ctx, cancel := context.WithCancel(t.Context())
	h, wait := newHandler(ctx)
	for path, want := range map[string]int{"/": 200, "/healthz": 200, "/api/v1/jobs": 200, "/nope.js": 404} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Errorf("%s: got %d want %d", path, rec.Code, want)
		}
	}
	cancel()
	wait()
}
