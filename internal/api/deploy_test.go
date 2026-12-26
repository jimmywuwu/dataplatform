package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStateSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, _, i := managedStore(t, "job-0002")
	s.mu.Lock()
	s.instances[i.ID].K8sRef, s.instances[i.ID].pending = "ref-x", "stop"
	s.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.RunPersister(ctx, path, time.Hour)

	r := NewStore()
	if ok, err := r.Load(path); !ok || err != nil {
		t.Fatalf("load: %v %v", ok, err)
	}
	a, _ := s.marshal()
	b, _ := r.marshal()
	if string(a) != string(b) {
		t.Fatal("restored store differs")
	}
	if x := r.instances[i.ID]; !x.managed || x.pending != "stop" || x.K8sRef != "ref-x" {
		t.Fatalf("workload link lost: %+v", x)
	}
	if ok, err := NewStore().Load(path + ".none"); ok || err != nil {
		t.Fatal("a missing file is a fresh start")
	}
	_ = os.WriteFile(path, []byte("{broken"), 0o600)
	if _, err := NewStore().Load(path); err == nil {
		t.Fatal("a corrupt file must be an error")
	}
}

func TestSchedule(t *testing.T) {
	s, _, first := managedStore(t, "job-0002") // leaves an active instance
	for id := range s.instances {              // drop the sample runs of the job
		if id != first.ID {
			delete(s.instances, id)
		}
	}
	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	set := func(id, expr, tz string) (Job, error) {
		return s.UpdateJob(id, JobPatch{Schedule: &expr, Timezone: &tz})
	}
	for _, bad := range [][2]string{{"* * *", "UTC"}, {"61 * * * *", "UTC"}, {"0 6 * * *", "Mars/Base"}, {"0 0 30 2 *", "UTC"}} {
		if _, err := set("job-0002", bad[0], bad[1]); err == nil {
			t.Fatalf("%v must be rejected", bad)
		}
	}
	if _, err := set("job-0001", "0 6 * * *", "UTC"); err == nil {
		t.Fatal("a streaming job cannot have a schedule")
	}
	j, err := set("job-0002", "0 6 * * *", "Asia/Taipei")
	if err != nil || !j.NextRunAt.Equal(time.Date(2026, 12, 26, 22, 0, 0, 0, time.UTC)) {
		t.Fatalf("next run %v %v", j.NextRunAt, err)
	}
	count := func() (n int) {
		for _, i := range s.ListInstances("", "", "job-0002") {
			if i.Trigger == "cron" && i.managed {
				n++
			}
		}
		return
	}
	s.RunDue()
	now = now.Add(23 * time.Hour)
	s.RunDue() // due, but the manual run is still active
	if count() != 0 {
		t.Fatal("must not run early or overlap")
	}
	if _, err := s.Stop(first.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(72 * time.Hour) // three runs missed: made up for once
	s.RunDue()
	s.RunDue()
	if count() != 1 {
		t.Fatalf("got %d cron runs, want 1", count())
	}
	if j, _ = set("job-0002", "", ""); j.NextRunAt != nil || j.Schedule != "" {
		t.Fatal("schedule not cleared")
	}
}

func TestProtect(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	h := Protect(ok, "s3cret")
	code := func(method, path string, f func(*http.Request)) int {
		r := httptest.NewRequest(method, path, nil)
		if f != nil {
			f(r)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	bearer := func(r *http.Request) { r.Header.Set("Authorization", "Bearer s3cret") }
	for name, c := range map[string][2]int{
		"no credentials": {code("GET", "/api/v1/jobs", nil), 401},
		"static page":    {code("GET", "/", nil), 401},
		"health":         {code("GET", "/healthz", nil), 200},
		"bearer":         {code("GET", "/api/v1/jobs", bearer), 200},
		"basic":          {code("GET", "/", func(r *http.Request) { r.SetBasicAuth("me", "s3cret") }), 200},
		"wrong":          {code("GET", "/", func(r *http.Request) { r.SetBasicAuth("me", "nope") }), 401},
		"cross-site":     {code("POST", "/api/v1/jobs", func(r *http.Request) { bearer(r); r.Header.Set("Sec-Fetch-Site", "cross-site") }), 403},
	} {
		if c[0] != c[1] {
			t.Errorf("%s: got %d want %d", name, c[0], c[1])
		}
	}
}
