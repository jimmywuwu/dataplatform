package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestMux() *http.ServeMux {
	s := NewStore()
	s.Seed()
	m := http.NewServeMux()
	(&Server{Store: s}).Routes(m)
	return m
}

func do(m *http.ServeMux, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestSubmitAndStop(t *testing.T) {
	m := newTestMux()
	rec := do(m, "POST", "/api/v1/jobs/job-0002/instances", `{"trigger":"manual"}`)
	if rec.Code != 201 {
		t.Fatalf("submit: %d %s", rec.Code, rec.Body)
	}
	var i Instance
	_ = json.Unmarshal(rec.Body.Bytes(), &i)
	if i.State != StateQueued || i.Engine != "spark" {
		t.Fatalf("unexpected instance %+v", i)
	}
	if rec := do(m, "POST", "/api/v1/instances/"+i.ID+"/stop", ""); rec.Code != 200 {
		t.Fatalf("stop: %d", rec.Code)
	}
	if rec := do(m, "POST", "/api/v1/instances/"+i.ID+"/stop", ""); rec.Code != 409 {
		t.Fatalf("second stop should conflict, got %d", rec.Code)
	}
}

func TestSavepointOnlyForRunningFlink(t *testing.T) {
	m := newTestMux()
	if rec := do(m, "POST", "/api/v1/instances/inst-0141/savepoint", ""); rec.Code != 200 {
		t.Fatalf("flink running: %d", rec.Code)
	}
	if rec := do(m, "POST", "/api/v1/instances/inst-0152/savepoint", ""); rec.Code != 409 {
		t.Fatalf("spark should conflict, got %d", rec.Code)
	}
}

func TestFilterAndNotFound(t *testing.T) {
	m := newTestMux()
	var out []Instance
	_ = json.Unmarshal(do(m, "GET", "/api/v1/instances?engine=flink", "").Body.Bytes(), &out)
	for _, i := range out {
		if i.Engine != "flink" {
			t.Fatalf("filter leaked %s", i.Engine)
		}
	}
	if do(m, "GET", "/api/v1/instances/nope", "").Code != 404 {
		t.Fatal("want 404")
	}
	if do(m, "POST", "/api/v1/jobs", `{"name":"x","type":"bad"}`).Code != 400 {
		t.Fatal("want 400 for bad type")
	}
}
