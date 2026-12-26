package api

import (
	"encoding/json"
	"testing"
)

func TestPythonJobConfigAndSubmit(t *testing.T) {
	m := newTestMux()
	rec := do(m, "POST", "/api/v1/jobs", `{"name":"ods-sec","type":"python-batch"}`)
	if rec.Code != 201 {
		t.Fatalf("job: %d %s", rec.Code, rec.Body)
	}
	var j Job
	_ = json.Unmarshal(rec.Body.Bytes(), &j)
	put := func(body string) int { return do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", body).Code }
	if put(`{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/x.jar"}`) != 400 {
		t.Fatal("a jar is not a python artifact")
	}
	if put(`{"engineVersion":"3.5.5","artifactUri":"s3://spark-artifacts/fp.pyz"}`) != 400 {
		t.Fatal("spark version must not be accepted for python")
	}
	if put(`{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/fp.pyz","conf":{"spark.x":"1"}}`) != 400 {
		t.Fatal("conf keys must be env var names")
	}
	if put(`{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/fp.pyz","conf":{"AWS_SECRET_ACCESS_KEY":"x"}}`) != 400 {
		t.Fatal("platform-managed env must be rejected")
	}
	for _, sec := range []string{`["dp-s3-credentials"]`, `["job-"]`, `["job-a","KEY=value"]`} {
		if put(`{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/fp.pyz","secrets":`+sec+`}`) != 400 {
			t.Fatalf("secrets %s must be rejected", sec)
		}
	}
	if put(`{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/fp.pyz","secrets":["job-finance"]}`) != 200 {
		t.Fatal("a job- secret must be accepted")
	}
	rec = do(m, "PUT", "/api/v1/jobs/"+j.ID+"/config", `{"engineVersion":"3.12","artifactUri":"s3://spark-artifacts/fp.pyz","args":["ingest","all"],"conf":{"FP_STORE":"s3://finance/"}}`)
	if rec.Code != 200 {
		t.Fatalf("config: %d %s", rec.Code, rec.Body)
	}
	var v JobVersion
	_ = json.Unmarshal(rec.Body.Bytes(), &v)
	if v.Config.Python == nil || v.Config.Python.CPU != 1 || v.Config.Python.TimeoutMinutes != 60 || v.Config.Spark != nil {
		t.Fatalf("defaults not applied: %+v", v.Config)
	}
	rec = do(m, "POST", "/api/v1/jobs/"+j.ID+"/instances", `{}`)
	var i Instance
	_ = json.Unmarshal(rec.Body.Bytes(), &i)
	if rec.Code != 201 || i.Engine != "python" || i.Mode != "batch" || i.CPU != 1 || i.MemGiB != 1 {
		t.Fatalf("submit: %d %+v", rec.Code, i)
	}
}
