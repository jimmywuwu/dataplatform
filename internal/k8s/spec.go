// Package k8s turns platform jobs into SparkApplication / FlinkDeployment resources and maps their status back.
package k8s

import (
	"fmt"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/jimmywuwu/dataplatform/internal/api"
)

type Config struct {
	Namespace      string // namespace the operators watch
	S3Endpoint     string // in-cluster S3 endpoint used by the artifact downloader, e.g. http://s3.dp-infra.svc.cluster.local:9000
	SecretName     string // secret in Namespace holding AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
	FetchImage     string // image with the aws cli
	SparkSA        string
	FlinkSA        string
	CheckpointBkt  string // bucket for Flink checkpoints / savepoints
	TTLSeconds     int64  // finished Spark applications are removed after this long
	RunAsFetchUser int64
}

func (c Config) withDefaults() Config {
	if c.Namespace == "" {
		c.Namespace = "default"
	}
	if c.SecretName == "" {
		c.SecretName = "dp-s3-credentials"
	}
	if c.FetchImage == "" {
		c.FetchImage = "amazon/aws-cli:2.22.0"
	}
	if c.SparkSA == "" {
		c.SparkSA = "spark-operator-spark"
	}
	if c.FlinkSA == "" {
		c.FlinkSA = "flink"
	}
	if c.CheckpointBkt == "" {
		c.CheckpointBkt = "checkpoints"
	}
	if c.TTLSeconds == 0 {
		c.TTLSeconds = 86400
	}
	return c
}

var fileRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)

// artifact splits s3://bucket/key and validates the file name (it is used as a path inside the pod).
func artifact(uri string, exts ...string) (file string, err error) {
	rest := strings.TrimPrefix(uri, "s3://")
	if rest == uri || !strings.Contains(rest, "/") {
		return "", fmt.Errorf("artifact must be s3://bucket/key, got %q", uri)
	}
	file = path.Base(rest)
	if !fileRe.MatchString(file) {
		return "", fmt.Errorf("artifact file name %q has unsupported characters (use letters, digits, . _ -)", file)
	}
	for _, e := range exts {
		if strings.HasSuffix(file, e) {
			return file, nil
		}
	}
	return "", fmt.Errorf("unsupported artifact type %q (supported: %s)", file, strings.Join(exts, ", "))
}

func engineInfo(engine, version string) (api.EngineVersion, error) {
	for _, e := range api.Engines {
		if e.Engine == engine && e.Version == version {
			return e, nil
		}
	}
	return api.EngineVersion{}, fmt.Errorf("no image for %s %s", engine, version)
}

func argsAny(a []string) []any {
	out := make([]any, len(a))
	for i, x := range a {
		out[i] = x
	}
	return out
}

func strMap(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// fetchInit downloads the artifact into the shared volume without a shell (no interpolation of user input).
func fetchInit(c Config, uri, file, dir string) map[string]any {
	secret := func(key string) map[string]any {
		return map[string]any{"name": key, "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": c.SecretName, "key": key}}}
	}
	return map[string]any{
		"name":         "fetch-artifact",
		"image":        c.FetchImage,
		"command":      []any{"aws", "--endpoint-url", c.S3Endpoint, "s3", "cp", uri, dir + "/" + file},
		"env":          []any{secret("AWS_ACCESS_KEY_ID"), secret("AWS_SECRET_ACCESS_KEY"), map[string]any{"name": "AWS_DEFAULT_REGION", "value": "us-east-1"}},
		"volumeMounts": []any{map[string]any{"name": "artifacts", "mountPath": dir}},
	}
}

func labels(i api.Instance) map[string]any {
	return map[string]any{"dataplatform/instance-id": i.ID, "dataplatform/job-id": i.JobID, "app.kubernetes.io/managed-by": "dataplatform"}
}

// SparkApp builds a SparkApplication for the instance.
func SparkApp(c Config, ref string, i api.Instance, v api.JobVersion) (map[string]any, error) {
	c = c.withDefaults()
	cfg := v.Config
	if cfg.Spark == nil {
		return nil, fmt.Errorf("version v%d has no Spark resources", v.Version)
	}
	file, err := artifact(cfg.ArtifactURI, ".jar", ".py")
	if err != nil {
		return nil, err
	}
	eng, err := engineInfo("spark", cfg.EngineVersion)
	if err != nil {
		return nil, err
	}
	img := eng.Image
	const dir = "/artifacts"
	typ := "Scala"
	spec := map[string]any{
		"mode": "cluster", "image": img, "imagePullPolicy": "IfNotPresent", "sparkVersion": cfg.EngineVersion,
		"mainApplicationFile": "local://" + dir + "/" + file,
		"restartPolicy":       map[string]any{"type": "Never"},
		"timeToLiveSeconds":   c.TTLSeconds,
		"sparkConf":           strMap(cfg.Conf),
		"volumes":             []any{map[string]any{"name": "artifacts", "emptyDir": map[string]any{}}},
	}
	// the UI is served through the API (/instances/{id}/ui/), so Spark must generate links under that prefix
	spec["sparkConf"].(map[string]any)["spark.ui.proxyBase"] = UIBase(i.ID)
	if strings.HasSuffix(file, ".py") {
		typ = "Python"
		spec["pythonVersion"] = "3"
	} else {
		spec["mainClass"] = cfg.MainClass
	}
	spec["type"] = typ
	if len(cfg.Args) > 0 {
		spec["arguments"] = argsAny(cfg.Args)
	}
	mount := []any{map[string]any{"name": "artifacts", "mountPath": dir}}
	sp := cfg.Spark
	spec["driver"] = map[string]any{
		"cores": int64(sp.DriverCores), "memory": sp.DriverMemory, "serviceAccount": c.SparkSA, "labels": labels(i),
		"volumeMounts": mount, "initContainers": []any{fetchInit(c, cfg.ArtifactURI, file, dir)},
	}
	spec["executor"] = map[string]any{
		"instances": int64(sp.ExecutorInstances), "cores": int64(sp.ExecutorCores), "memory": sp.ExecutorMemory, "labels": labels(i),
		"volumeMounts": mount, "initContainers": []any{fetchInit(c, cfg.ArtifactURI, file, dir)},
	}
	return map[string]any{
		"apiVersion": "sparkoperator.k8s.io/v1beta2", "kind": "SparkApplication",
		"metadata": map[string]any{"name": ref, "namespace": c.Namespace, "labels": labels(i)},
		"spec":     spec,
	}, nil
}

// toMi converts 1g / 512m to a Mi string Flink's operator accepts.
func toMi(m string) string {
	n, _ := strconv.Atoi(m[:len(m)-1])
	if m[len(m)-1] == 'g' {
		n *= 1024
	}
	return strconv.Itoa(n) + "m"
}

// FlinkVersionKey maps "1.20" to the operator's "v1_20".
func FlinkVersionKey(v string) string { return "v" + strings.ReplaceAll(v, ".", "_") }

// FlinkApp builds a FlinkDeployment (application mode, one cluster per instance).
func FlinkApp(c Config, ref string, i api.Instance, v api.JobVersion) (map[string]any, error) {
	c = c.withDefaults()
	cfg := v.Config
	if cfg.Flink == nil {
		return nil, fmt.Errorf("version v%d has no Flink resources", v.Version)
	}
	file, err := artifact(cfg.ArtifactURI, ".jar")
	if err != nil {
		return nil, err
	}
	eng, err := engineInfo("flink", cfg.EngineVersion)
	if err != nil {
		return nil, err
	}
	img := eng.Image
	const dir = "/opt/flink/usrlib"
	fl := cfg.Flink
	conf := strMap(cfg.Conf)
	conf["taskmanager.numberOfTaskSlots"] = strconv.Itoa(fl.TaskSlots)
	env := []any{}
	if fl.UpgradeMode != "stateless" {
		// Checkpoints/savepoints go to S3 through the bundled s3 plugin; credentials come from the environment.
		base := "s3://" + c.CheckpointBkt + "/" + ref
		conf["state.savepoints.dir"] = base + "/savepoints"
		conf["state.checkpoints.dir"] = base + "/checkpoints"
		conf["s3.endpoint"] = c.S3Endpoint
		conf["s3.path.style.access"] = "true"
		if fl.UpgradeMode == "last-state" {
			conf["high-availability.type"] = "kubernetes"
			conf["high-availability.storageDir"] = base + "/ha"
		}
		env = append(env,
			map[string]any{"name": "ENABLE_BUILT_IN_PLUGINS", "value": "flink-s3-fs-hadoop-" + eng.Patch + ".jar"},
			map[string]any{"name": "AWS_ACCESS_KEY_ID", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": c.SecretName, "key": "AWS_ACCESS_KEY_ID"}}},
			map[string]any{"name": "AWS_SECRET_ACCESS_KEY", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": c.SecretName, "key": "AWS_SECRET_ACCESS_KEY"}}},
		)
	}
	main := map[string]any{"name": "flink-main-container", "volumeMounts": []any{map[string]any{"name": "artifacts", "mountPath": dir}}}
	if len(env) > 0 {
		main["env"] = env
	}
	job := map[string]any{
		"jarURI": "local://" + dir + "/" + file, "parallelism": int64(fl.Parallelism), "upgradeMode": fl.UpgradeMode, "state": "running",
	}
	if cfg.MainClass != "" {
		job["entryClass"] = cfg.MainClass
	}
	if len(cfg.Args) > 0 {
		job["args"] = argsAny(cfg.Args)
	}
	return map[string]any{
		"apiVersion": "flink.apache.org/v1beta1", "kind": "FlinkDeployment",
		"metadata": map[string]any{"name": ref, "namespace": c.Namespace, "labels": labels(i)},
		"spec": map[string]any{
			"image": img, "imagePullPolicy": "IfNotPresent", "flinkVersion": FlinkVersionKey(cfg.EngineVersion), "serviceAccount": c.FlinkSA,
			"flinkConfiguration": conf,
			"jobManager":         map[string]any{"resource": map[string]any{"memory": toMi(fl.JobManagerMemory), "cpu": float64(1)}},
			"taskManager":        map[string]any{"resource": map[string]any{"memory": toMi(fl.TaskManagerMemory), "cpu": float64(fl.TaskSlots)}},
			"podTemplate": map[string]any{"spec": map[string]any{
				"initContainers": []any{fetchInit(c, cfg.ArtifactURI, file, dir)},
				"containers":     []any{main},
				"volumes":        []any{map[string]any{"name": "artifacts", "emptyDir": map[string]any{}}},
			}},
			"job": job,
		},
	}, nil
}

func str(m map[string]any, path ...string) string {
	var cur any = m
	for _, p := range path {
		mm, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur = mm[p]
	}
	s, _ := cur.(string)
	return s
}

// MapSpark converts SparkApplication.status into a platform state.
func MapSpark(status map[string]any) (api.State, string) {
	msg := str(status, "applicationState", "errorMessage")
	switch str(status, "applicationState", "state") {
	case "", "NEW", "SUBMITTED", "PENDING_RERUN", "INVALIDATING":
		return api.StateSubmitted, msg
	case "RUNNING":
		return api.StateRunning, ""
	case "COMPLETED", "SUCCEEDING":
		return api.StateSucceeded, ""
	case "FAILED", "SUBMISSION_FAILED", "FAILING":
		if msg == "" {
			msg = "application failed"
		}
		return api.StateFailed, msg
	}
	return api.StateSubmitted, msg
}

// MapFlink converts FlinkDeployment.status into a platform state.
func MapFlink(status map[string]any) (api.State, string) {
	msg := str(status, "error")
	if len(msg) > 400 {
		msg = msg[:400] + "..."
	}
	job := str(status, "jobStatus", "state")
	life := str(status, "lifecycleState")
	switch {
	case job == "RUNNING":
		return api.StateRunning, ""
	case life == "SUSPENDED":
		return api.StateSuspended, ""
	case life == "UPGRADING" || life == "ROLLING_BACK":
		return api.StateUpgrading, msg
	case job == "FINISHED":
		return api.StateSucceeded, ""
	case job == "CANCELED" || job == "CANCELLING":
		return api.StateKilled, ""
	case job == "FAILED" || life == "FAILED":
		if msg == "" {
			msg = "job failed"
		}
		return api.StateFailed, msg
	}
	return api.StateSubmitted, msg
}

// LastSavepoint returns the newest savepoint the operator knows about: a manual one (lastSavepoint / history)
// or the one taken when the job was suspended or upgraded.
func LastSavepoint(status map[string]any) string {
	if v := str(status, "jobStatus", "savepointInfo", "lastSavepoint", "location"); v != "" {
		return v
	}
	if js, ok := status["jobStatus"].(map[string]any); ok {
		if si, ok := js["savepointInfo"].(map[string]any); ok {
			if h, ok := si["savepointHistory"].([]any); ok && len(h) > 0 {
				if last, ok := h[len(h)-1].(map[string]any); ok {
					if loc, _ := last["location"].(string); loc != "" {
						return loc
					}
				}
			}
		}
	}
	return str(status, "jobStatus", "upgradeSavepointPath")
}

func sortedKeys(m map[string]any) []string {
	k := make([]string, 0, len(m))
	for x := range m {
		k = append(k, x)
	}
	sort.Strings(k)
	return k
}

// UIBase is the public path prefix under which an instance's Spark/Flink web UI is proxied.
func UIBase(instanceID string) string { return "/api/v1/instances/" + instanceID + "/ui" }

// toQuantity converts 1g / 512m to a Kubernetes quantity (1Gi / 512Mi).
func toQuantity(m string) string {
	if m[len(m)-1] == 'g' {
		return m[:len(m)-1] + "Gi"
	}
	return m[:len(m)-1] + "Mi"
}

// jobDeadlineSlack is how much longer the Job may live than its pod. The pod's own deadline normally ends the run and
// keeps the pod (and its log); the Job's deadline deletes the pod, so it only covers pods that never got scheduled.
const jobDeadlineSlack = 600

// PythonJob builds a batch/v1 Job that runs `python /artifacts/<file> <args...>` in the platform's python runtime image.
// Conf entries become environment variables; S3 credentials and endpoint are injected by the platform.
func PythonJob(c Config, ref string, i api.Instance, v api.JobVersion) (map[string]any, error) {
	c = c.withDefaults()
	cfg := v.Config
	if cfg.Python == nil {
		return nil, fmt.Errorf("version v%d has no python resources", v.Version)
	}
	file, err := artifact(cfg.ArtifactURI, ".py", ".pyz")
	if err != nil {
		return nil, err
	}
	eng, err := engineInfo("python", cfg.EngineVersion)
	if err != nil {
		return nil, err
	}
	const dir = "/artifacts"
	py := cfg.Python
	secret := func(key string) map[string]any {
		return map[string]any{"name": key, "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": c.SecretName, "key": key}}}
	}
	env := []any{}
	for _, k := range sortedKeys(strMap(cfg.Conf)) {
		env = append(env, map[string]any{"name": k, "value": cfg.Conf[k]})
	}
	env = append(env,
		secret("AWS_ACCESS_KEY_ID"), secret("AWS_SECRET_ACCESS_KEY"),
		map[string]any{"name": "AWS_DEFAULT_REGION", "value": "us-east-1"},
		map[string]any{"name": "S3_ENDPOINT", "value": c.S3Endpoint},
		map[string]any{"name": "DP_INSTANCE_ID", "value": i.ID},
		map[string]any{"name": "DP_JOB_ID", "value": i.JobID},
		map[string]any{"name": "DP_JOB_VERSION", "value": strconv.Itoa(v.Version)},
		map[string]any{"name": "DP_WORKLOAD", "value": ref},
	)
	envFrom := []any{} // entries in env win over these, so a secret cannot replace platform variables
	for _, n := range cfg.Secrets {
		envFrom = append(envFrom, map[string]any{"secretRef": map[string]any{"name": n}})
	}
	timeout := int64(py.TimeoutMinutes) * 60
	cmd := append([]any{"python", dir + "/" + file}, argsAny(cfg.Args)...)
	res := map[string]any{"cpu": strconv.Itoa(py.CPU), "memory": toQuantity(py.Memory)}
	main := map[string]any{
		"name": "main", "image": eng.Image, "imagePullPolicy": "IfNotPresent", "command": cmd, "env": env, "envFrom": envFrom,
		"workingDir":   "/work",
		"resources":    map[string]any{"requests": res, "limits": res},
		"volumeMounts": []any{map[string]any{"name": "artifacts", "mountPath": dir}, map[string]any{"name": "work", "mountPath": "/work"}},
	}
	return map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": ref, "namespace": c.Namespace, "labels": labels(i)},
		"spec": map[string]any{
			"backoffLimit":            int64(0), // a failed run is reported, not retried behind the user's back
			"ttlSecondsAfterFinished": c.TTLSeconds,
			"activeDeadlineSeconds":   timeout + jobDeadlineSlack,
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels(i)},
				"spec": map[string]any{
					"restartPolicy":                "Never",
					"automountServiceAccountToken": false, // the program has no business with the Kubernetes API
					"activeDeadlineSeconds":        timeout,
					"initContainers":               []any{fetchInit(c, cfg.ArtifactURI, file, dir)},
					"containers":                   []any{main},
					"volumes": []any{
						map[string]any{"name": "artifacts", "emptyDir": map[string]any{}},
						map[string]any{"name": "work", "emptyDir": map[string]any{}},
					},
				},
			},
		},
	}, nil
}

// MapJob converts batch/v1 Job.status into a platform state.
func MapJob(status map[string]any) (api.State, string) {
	if conds, ok := status["conditions"].([]any); ok {
		for _, x := range conds {
			cd, _ := x.(map[string]any)
			if cd["status"] != "True" {
				continue
			}
			switch cd["type"] {
			case "Complete":
				return api.StateSucceeded, ""
			case "Failed":
				msg, _ := cd["message"].(string)
				if r, _ := cd["reason"].(string); r != "" {
					msg = strings.TrimSpace(r + ": " + msg)
				}
				if msg == "" {
					msg = "job failed"
				}
				return api.StateFailed, msg
			}
		}
	}
	num := func(k string) int64 {
		switch n := status[k].(type) {
		case int64:
			return n
		case float64:
			return int64(n)
		}
		return 0
	}
	if num("ready") > 0 {
		return api.StateRunning, ""
	}
	return api.StateSubmitted, ""
}

// PodNote says in plain words why a python job's pod failed or is stuck ("" when there is nothing to say).
// The Job itself only reports BackoffLimitExceeded.
func PodNote(p *corev1.Pod) string {
	if p.Status.Reason == "DeadlineExceeded" {
		if d := p.Spec.ActiveDeadlineSeconds; d != nil {
			return fmt.Sprintf("timed out after %d minutes", *d/60)
		}
		return "timed out"
	}
	note := func(cs corev1.ContainerStatus, failed string) string {
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			if t.Reason == "OOMKilled" {
				return failed + ": out of memory (OOMKilled)"
			}
			return fmt.Sprintf("%s: exit code %d", failed, t.ExitCode)
		}
		if w := cs.State.Waiting; w != nil && w.Reason != "" && w.Reason != "PodInitializing" && w.Reason != "ContainerCreating" {
			return strings.TrimSuffix("cannot start: "+w.Reason+": "+w.Message, ": ")
		}
		return ""
	}
	for _, cs := range p.Status.InitContainerStatuses {
		if n := note(cs, "artifact download failed"); n != "" {
			return n
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if n := note(cs, "program failed"); n != "" {
			return n
		}
	}
	return ""
}
