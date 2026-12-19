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

func TestFoldersJobsAndConfig(t *testing.T) {
	m := newTestMux()
	rec := do(m, "POST", "/api/v1/folders", `{"name":"team-a"}`)
	if rec.Code != 201 {
		t.Fatalf("folder: %d %s", rec.Code, rec.Body)
	}
	var f Folder
	_ = json.Unmarshal(rec.Body.Bytes(), &f)
	if do(m, "POST", "/api/v1/folders", `{"name":"TEAM-A"}`).Code != 409 {
		t.Fatal("duplicate folder name (case-insensitive) should be 409")
	}
	if do(m, "POST", "/api/v1/folders", `{"name":"a/b"}`).Code != 400 {
		t.Fatal("slash in name should be 400")
	}
	rec = do(m, "POST", "/api/v1/jobs", `{"name":"wc","type":"spark-batch","folderId":"`+f.ID+`"}`)
	if rec.Code != 201 {
		t.Fatalf("job: %d %s", rec.Code, rec.Body)
	}
	var j Job
	_ = json.Unmarshal(rec.Body.Bytes(), &j)
	if rec := do(m, "POST", "/api/v1/jobs/"+j.ID+"/instances", `{}`); rec.Code != 400 {
		t.Fatalf("run without config should be 400, got %d", rec.Code)
	}
	bad := `{"engineVersion":"9.9","artifactUri":"s3://spark-artifacts/jars/wc.jar","mainClass":"a.B"}`
	if do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", bad).Code != 400 {
		t.Fatal("unknown engine version should be 400")
	}
	noMain := `{"engineVersion":"3.5.5","artifactUri":"s3://spark-artifacts/jars/wc.jar"}`
	if do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", noMain).Code != 400 {
		t.Fatal("jar without mainClass should be 400")
	}
	managed := `{"engineVersion":"3.5.5","artifactUri":"s3://spark-artifacts/x.py","conf":{"spark.master":"local"}}`
	if do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", managed).Code != 400 {
		t.Fatal("platform-managed conf should be 400")
	}
	tooBig := `{"engineVersion":"3.5.5","artifactUri":"s3://spark-artifacts/x.py","spark":{"driverCores":1,"driverMemory":"1g","executorInstances":500,"executorCores":1,"executorMemory":"1g"}}`
	if do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", tooBig).Code != 400 {
		t.Fatal("executorInstances over the guardrail should be 400")
	}
	good := `{"engineVersion":"3.5.5","artifactUri":"s3://spark-artifacts/jars/wc.jar","mainClass":"a.B","args":["x"]}`
	if rec := do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", good); rec.Code != 200 {
		t.Fatalf("config: %d %s", rec.Code, rec.Body)
	}
	if rec := do(m, "POST", "/api/v1/jobs/"+j.ID+"/instances", `{}`); rec.Code != 201 {
		t.Fatalf("run: %d %s", rec.Code, rec.Body)
	}
	if do(m, "DELETE", "/api/v1/folders/"+f.ID, "").Code != 409 {
		t.Fatal("non-empty folder delete should be 409")
	}
	if do(m, "DELETE", "/api/v1/jobs/"+j.ID, "").Code != 409 {
		t.Fatal("delete with an active instance should be 409")
	}
	var d struct {
		Versions []JobVersion `json:"versions"`
	}
	_ = json.Unmarshal(do(m, "GET", "/api/v1/jobs/"+j.ID, "").Body.Bytes(), &d)
	if len(d.Versions) != 1 || d.Versions[0].Version != 1 {
		t.Fatalf("versions: %+v", d.Versions)
	}
}

func TestChangeTypeRequiresNewConfig(t *testing.T) {
	m := newTestMux()
	// inst-0153 is queued for job-0003 (active), so it cannot change type
	if do(m, "PATCH", "/api/v1/jobs/job-0003", `{"type":"flink-streaming"}`).Code != 409 {
		t.Fatal("type change with active instance should be 409")
	}
	// job-0005 has only a failed instance, so the type may change but then needs a new config
	if do(m, "PATCH", "/api/v1/jobs/job-0005", `{"type":"flink-streaming"}`).Code != 200 {
		t.Fatal("type change should succeed")
	}
	if do(m, "POST", "/api/v1/jobs/job-0005/instances", `{}`).Code != 400 {
		t.Fatal("running after an engine change without a new config should be 400")
	}
}
