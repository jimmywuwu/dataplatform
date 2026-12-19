package k8s

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/jimmywuwu/dataplatform/internal/api"
)

var testCfg = Config{Namespace: "default", S3Endpoint: "http://s3.example:9000"}

func sparkVer() api.JobVersion {
	return api.JobVersion{Version: 3, Config: api.JobConfig{
		EngineVersion: "3.5.5", ArtifactURI: "s3://spark-artifacts/jars/pi.jar", MainClass: "org.apache.spark.examples.SparkPi",
		Args: []string{"100"}, Conf: map[string]string{"spark.sql.shuffle.partitions": "8"},
		Spark: &api.SparkSpec{DriverCores: 1, DriverMemory: "1g", ExecutorInstances: 3, ExecutorCores: 2, ExecutorMemory: "2g"}}}
}

func TestSparkAppShape(t *testing.T) {
	obj, err := SparkApp(testCfg, "inst-0001-abc", api.Instance{ID: "inst-0001", JobID: "job-1"}, sparkVer())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := json.Marshal(obj); err != nil { // must be JSON-serialisable (no stray int types)
		t.Fatal(err)
	}
	spec := obj["spec"].(map[string]any)
	if spec["mainApplicationFile"] != "local:///artifacts/pi.jar" || spec["mainClass"] != "org.apache.spark.examples.SparkPi" || spec["type"] != "Scala" {
		t.Fatalf("unexpected spec: %v", spec)
	}
	if spec["image"] != "apache/spark:3.5.5" {
		t.Fatalf("image %v", spec["image"])
	}
	ex := spec["executor"].(map[string]any)
	if ex["instances"] != int64(3) || ex["memory"] != "2g" {
		t.Fatalf("executor %v", ex)
	}
	// the downloader is exec'd without a shell and credentials come from a secret reference
	init := spec["driver"].(map[string]any)["initContainers"].([]any)[0].(map[string]any)
	cmd := init["command"].([]any)
	if cmd[0] != "aws" || cmd[len(cmd)-2] != "s3://spark-artifacts/jars/pi.jar" || cmd[len(cmd)-1] != "/artifacts/pi.jar" {
		t.Fatalf("download command %v", cmd)
	}
	raw, _ := json.Marshal(obj)
	if strings.Contains(string(raw), "dev-s3-secret") {
		t.Fatal("credentials must never be embedded")
	}
}

func TestSparkPython(t *testing.T) {
	v := sparkVer()
	v.Config.ArtifactURI = "s3://spark-artifacts/pyspark/job.py"
	obj, err := SparkApp(testCfg, "r", api.Instance{ID: "i"}, v)
	if err != nil {
		t.Fatal(err)
	}
	spec := obj["spec"].(map[string]any)
	if spec["type"] != "Python" || spec["mainApplicationFile"] != "local:///artifacts/job.py" {
		t.Fatalf("%v", spec)
	}
	if _, has := spec["mainClass"]; has {
		t.Fatal("python must not set mainClass")
	}
}

func TestArtifactRejectsBadNames(t *testing.T) {
	for _, u := range []string{"s3://b/x y.jar", "s3://b/$(id).jar", "s3://b/a;b.jar", "http://x/a.jar", "s3://b/noext", "s3://b/a.sql"} {
		v := sparkVer()
		v.Config.ArtifactURI = u
		if _, err := SparkApp(testCfg, "r", api.Instance{ID: "i"}, v); err == nil {
			t.Fatalf("%q should be rejected", u)
		}
	}
}

func flinkVer(mode string) api.JobVersion {
	return api.JobVersion{Version: 2, Config: api.JobConfig{
		EngineVersion: "1.20", ArtifactURI: "s3://spark-artifacts/jars/sm.jar", Conf: map[string]string{},
		Flink: &api.FlinkSpec{Parallelism: 4, TaskSlots: 2, JobManagerMemory: "1g", TaskManagerMemory: "2g", UpgradeMode: mode}}}
}

func TestFlinkStatelessAndSavepoint(t *testing.T) {
	obj, err := FlinkApp(testCfg, "r", api.Instance{ID: "i"}, flinkVer("stateless"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := json.Marshal(obj); err != nil {
		t.Fatal(err)
	}
	spec := obj["spec"].(map[string]any)
	if spec["flinkVersion"] != "v1_20" || spec["image"] != "flink:1.20.6" {
		t.Fatalf("%v", spec)
	}
	conf := spec["flinkConfiguration"].(map[string]any)
	if _, has := conf["state.savepoints.dir"]; has {
		t.Fatal("stateless must not configure savepoints")
	}
	if spec["taskManager"].(map[string]any)["resource"].(map[string]any)["memory"] != "2048m" {
		t.Fatalf("memory conversion: %v", spec["taskManager"])
	}
	job := spec["job"].(map[string]any)
	if job["jarURI"] != "local:///opt/flink/usrlib/sm.jar" || job["state"] != "running" || job["parallelism"] != int64(4) {
		t.Fatalf("job %v", job)
	}

	obj, _ = FlinkApp(testCfg, "ref1", api.Instance{ID: "i"}, flinkVer("last-state"))
	conf = obj["spec"].(map[string]any)["flinkConfiguration"].(map[string]any)
	pluginEnv := obj["spec"].(map[string]any)["podTemplate"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["env"].([]any)[0].(map[string]any)
	if pluginEnv["value"] != "flink-s3-fs-hadoop-1.20.6.jar" {
		t.Fatalf("plugin jar must match the image's patch release, got %v", pluginEnv["value"])
	}
	if conf["state.savepoints.dir"] != "s3://checkpoints/ref1/savepoints" || conf["high-availability.type"] != "kubernetes" {
		t.Fatalf("last-state conf %v", conf)
	}
}

func TestMapSpark(t *testing.T) {
	cases := map[string]api.State{"": api.StateSubmitted, "SUBMITTED": api.StateSubmitted, "RUNNING": api.StateRunning, "COMPLETED": api.StateSucceeded, "FAILED": api.StateFailed, "SUBMISSION_FAILED": api.StateFailed}
	for in, want := range cases {
		got, _ := MapSpark(map[string]any{"applicationState": map[string]any{"state": in, "errorMessage": "boom"}})
		if got != want {
			t.Errorf("spark %q: got %s want %s", in, got, want)
		}
	}
	if st, msg := MapSpark(nil); st != api.StateSubmitted || msg != "" {
		t.Fatalf("nil status: %s %q", st, msg)
	}
}

func TestMapFlink(t *testing.T) {
	cases := []struct {
		job, life string
		want      api.State
	}{
		{"RUNNING", "STABLE", api.StateRunning}, {"", "SUSPENDED", api.StateSuspended}, {"", "UPGRADING", api.StateUpgrading},
		{"FINISHED", "STABLE", api.StateSucceeded}, {"CANCELED", "STABLE", api.StateKilled}, {"FAILED", "STABLE", api.StateFailed},
		{"", "CREATED", api.StateSubmitted}, {"RECONCILING", "DEPLOYED", api.StateSubmitted},
	}
	for _, c := range cases {
		got, _ := MapFlink(map[string]any{"jobStatus": map[string]any{"state": c.job}, "lifecycleState": c.life})
		if got != c.want {
			t.Errorf("flink job=%q life=%q: got %s want %s", c.job, c.life, got, c.want)
		}
	}
}

func TestLastSavepointSources(t *testing.T) {
	js := func(m map[string]any) map[string]any { return map[string]any{"jobStatus": m} }
	if got := LastSavepoint(js(map[string]any{"savepointInfo": map[string]any{"lastSavepoint": map[string]any{"location": "s3://a"}}})); got != "s3://a" {
		t.Fatalf("lastSavepoint: %q", got)
	}
	hist := map[string]any{"savepointInfo": map[string]any{"savepointHistory": []any{map[string]any{"location": "s3://old"}, map[string]any{"location": "s3://new"}}}}
	if got := LastSavepoint(js(hist)); got != "s3://new" {
		t.Fatalf("history: %q", got)
	}
	if got := LastSavepoint(js(map[string]any{"upgradeSavepointPath": "s3://up", "savepointInfo": map[string]any{"savepointHistory": []any{}}})); got != "s3://up" {
		t.Fatalf("upgrade path: %q", got)
	}
	if LastSavepoint(nil) != "" {
		t.Fatal("nil status")
	}
}
