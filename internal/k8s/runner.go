package k8s

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	pathpkg "path"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/jimmywuwu/dataplatform/internal/api"
)

var (
	sparkGVR = schema.GroupVersionResource{Group: "sparkoperator.k8s.io", Version: "v1beta2", Resource: "sparkapplications"}
	flinkGVR = schema.GroupVersionResource{Group: "flink.apache.org", Version: "v1beta1", Resource: "flinkdeployments"}
	jobGVR   = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}
)

// Runner implements api.Runner against a real cluster.
type Runner struct {
	cfg Config
	dyn dynamic.Interface
	cs  kubernetes.Interface
}

func restConfig(kubeContext string) (*rest.Config, error) {
	if c, err := rest.InClusterConfig(); err == nil {
		return c, nil
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: kubeContext}).ClientConfig()
}

// New connects to the cluster and makes sure the S3 credentials secret exists in the job namespace.
func New(ctx context.Context, cfg Config, kubeContext, accessKey, secretKey string) (*Runner, error) {
	cfg = cfg.withDefaults()
	rc, err := restConfig(kubeContext)
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	dyn, err := dynamic.NewForConfig(rc)
	if err != nil {
		return nil, err
	}
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, err
	}
	r := &Runner{cfg: cfg, dyn: dyn, cs: cs}
	if accessKey != "" {
		if err := r.ensureSecret(ctx, accessKey, secretKey); err != nil {
			return nil, fmt.Errorf("s3 secret: %w", err)
		}
	}
	return r, nil
}

func (r *Runner) ensureSecret(ctx context.Context, ak, sk string) error {
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: r.cfg.SecretName, Namespace: r.cfg.Namespace, Labels: map[string]string{"app.kubernetes.io/managed-by": "dataplatform"}},
		StringData: map[string]string{"AWS_ACCESS_KEY_ID": ak, "AWS_SECRET_ACCESS_KEY": sk},
	}
	cli := r.cs.CoreV1().Secrets(r.cfg.Namespace)
	if cur, err := cli.Get(ctx, sec.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
		_, err = cli.Create(ctx, sec, metav1.CreateOptions{})
		return err
	} else if err != nil {
		return err
	} else if string(cur.Data["AWS_ACCESS_KEY_ID"]) == ak && string(cur.Data["AWS_SECRET_ACCESS_KEY"]) == sk {
		return nil // e.g. created by the Helm chart, which gives the API read access only
	}
	_, err := cli.Update(ctx, sec, metav1.UpdateOptions{})
	return err
}

func gvrFor(i api.Instance) schema.GroupVersionResource {
	switch i.Engine {
	case "flink":
		return flinkGVR
	case "python":
		return jobGVR
	}
	return sparkGVR
}

// mapStatus converts the workload status of any engine into a platform state.
func mapStatus(i api.Instance, status map[string]any) (api.State, string) {
	switch i.Engine {
	case "flink":
		return MapFlink(status)
	case "python":
		return MapJob(status)
	}
	return MapSpark(status)
}

func newRef(i api.Instance) string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return i.ID + "-" + hex.EncodeToString(b)
}

func (r *Runner) Create(ctx context.Context, i api.Instance, v api.JobVersion, _ string) (string, error) {
	ref := newRef(i)
	var obj map[string]any
	var err error
	switch i.Engine {
	case "flink":
		obj, err = FlinkApp(r.cfg, ref, i, v)
	case "python":
		obj, err = PythonJob(r.cfg, ref, i, v)
	default:
		obj, err = SparkApp(r.cfg, ref, i, v)
	}
	if err != nil {
		return "", err
	}
	_, err = r.dyn.Resource(gvrFor(i)).Namespace(r.cfg.Namespace).Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	return ref, nil
}

func (r *Runner) Delete(ctx context.Context, i api.Instance) error {
	pol := metav1.DeletePropagationBackground
	err := r.dyn.Resource(gvrFor(i)).Namespace(r.cfg.Namespace).Delete(ctx, i.K8sRef, metav1.DeleteOptions{PropagationPolicy: &pol})
	if apierrors.IsNotFound(err) {
		return api.ErrWorkloadGone
	}
	return err
}

func (r *Runner) patch(ctx context.Context, i api.Instance, body string) error {
	_, err := r.dyn.Resource(flinkGVR).Namespace(r.cfg.Namespace).Patch(ctx, i.K8sRef, types.MergePatchType, []byte(body), metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		return api.ErrWorkloadGone
	}
	return err
}

func (r *Runner) Suspend(ctx context.Context, i api.Instance) error {
	return r.patch(ctx, i, `{"spec":{"job":{"state":"suspended"}}}`)
}
func (r *Runner) Resume(ctx context.Context, i api.Instance) error {
	return r.patch(ctx, i, `{"spec":{"job":{"state":"running"}}}`)
}
func (r *Runner) Savepoint(ctx context.Context, i api.Instance) error {
	return r.patch(ctx, i, fmt.Sprintf(`{"spec":{"job":{"savepointTriggerNonce":%d}}}`, time.Now().UnixNano()/1e6))
}

func (r *Runner) Observe(ctx context.Context, i api.Instance) (api.Observation, error) {
	o, err := r.dyn.Resource(gvrFor(i)).Namespace(r.cfg.Namespace).Get(ctx, i.K8sRef, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return api.Observation{}, api.ErrWorkloadGone
	}
	if err != nil {
		return api.Observation{}, err
	}
	status, _ := o.Object["status"].(map[string]any)
	if i.Engine == "flink" {
		st, msg := MapFlink(status)
		return api.Observation{State: st, Message: msg, Savepoint: LastSavepoint(status)}, nil
	}
	st, msg := mapStatus(i, status)
	if i.Engine == "python" {
		if st == api.StateSubmitted && i.State == api.StateRunning {
			st = api.StateRunning // the pod is shutting down (no longer ready); the run has not gone back to waiting
		}
		if st == api.StateSubmitted || st == api.StateFailed {
			if pod, _, err := r.driverPod(ctx, i); err == nil {
				if n := PodNote(pod); n != "" {
					msg = n
				}
			}
		}
	}
	return api.Observation{State: st, Message: msg}, nil
}

func (r *Runner) driverPod(ctx context.Context, i api.Instance) (*corev1.Pod, string, error) {
	sel := "sparkoperator.k8s.io/app-name=" + i.K8sRef + ",spark-role=driver"
	container := "spark-kubernetes-driver"
	switch i.Engine {
	case "flink":
		sel, container = "app="+i.K8sRef+",component=jobmanager", "flink-main-container"
	case "python":
		sel, container = "job-name="+i.K8sRef, "main"
	}
	pods, err := r.cs.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, "", err
	}
	if len(pods.Items) == 0 {
		return nil, "", fmt.Errorf("no pod yet")
	}
	return &pods.Items[0], container, nil
}

func (r *Runner) containerLog(ctx context.Context, pod, container string, tail int) (string, error) {
	t := int64(tail)
	rc, err := r.cs.CoreV1().Pods(r.cfg.Namespace).GetLogs(pod, &corev1.PodLogOptions{Container: container, TailLines: &t}).Stream(ctx)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	b, _ := io.ReadAll(io.LimitReader(rc, 1<<20))
	return strings.TrimRight(string(b), "\n"), nil
}

// Logs: source "app" is the driver / job manager output; "submit" is everything that happens before it
// (operator status, Kubernetes events of the workload and its pod, and the artifact download).
func (r *Runner) Logs(ctx context.Context, i api.Instance, source string, tail int) (string, error) {
	pod, container, perr := r.driverPod(ctx, i)
	if source == "submit" {
		return r.submitLog(ctx, i, pod)
	}
	if perr != nil {
		return "", perr
	}
	if out, err := r.containerLog(ctx, pod.Name, container, tail); err == nil {
		return out, nil
	}
	return "", fmt.Errorf("pod %s (%s) has no readable application log yet", pod.Name, pod.Status.Phase)
}

func (r *Runner) submitLog(ctx context.Context, i api.Instance, pod *corev1.Pod) (string, error) {
	var b strings.Builder
	if o, err := r.dyn.Resource(gvrFor(i)).Namespace(r.cfg.Namespace).Get(ctx, i.K8sRef, metav1.GetOptions{}); err == nil {
		status, _ := o.Object["status"].(map[string]any)
		st, msg := mapStatus(i, status)
		fmt.Fprintf(&b, "== %s %s ==\nstate: %s %s\n", gvrFor(i).Resource, i.K8sRef, st, msg)
	}
	names := []string{i.K8sRef}
	if pod != nil {
		names = append(names, pod.Name)
	}
	type ev struct {
		t   time.Time
		txt string
	}
	var evs []ev
	for _, n := range names {
		list, err := r.cs.CoreV1().Events(r.cfg.Namespace).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + n})
		if err != nil {
			continue
		}
		for _, e := range list.Items {
			t := e.LastTimestamp.Time
			if t.IsZero() {
				t = e.EventTime.Time
			}
			evs = append(evs, ev{t, fmt.Sprintf("%s  %-7s %-22s %s", t.Format("15:04:05"), e.Type, e.Reason, e.Message)})
		}
	}
	sort.Slice(evs, func(a, c int) bool { return evs[a].t.Before(evs[c].t) })
	b.WriteString("\n== events ==\n")
	for _, e := range evs {
		b.WriteString(e.txt + "\n")
	}
	if pod != nil {
		if out, err := r.containerLog(ctx, pod.Name, "fetch-artifact", 200); err == nil && out != "" {
			b.WriteString("\n== artifact download (init container) ==\n" + out + "\n")
		}
	}
	return strings.TrimRight(b.String(), "\n"), nil
}

// ProxyUI streams the engine web UI through the Kubernetes API server's service proxy.
func (r *Runner) ProxyUI(ctx context.Context, i api.Instance, path, rawQuery string, w http.ResponseWriter) error {
	if i.Engine == "python" {
		return fmt.Errorf("python jobs have no web UI; read the application log instead")
	}
	svc := i.K8sRef + "-ui-svc:4040"
	if i.Engine == "flink" {
		svc = i.K8sRef + "-rest:8081"
	}
	svc = "http:" + svc // the Spark UI port is unnamed; without a scheme the API server assumes https
	if i.Engine != "flink" && path == "" {
		path = "jobs/" // Spark redirects "/" through its proxyBase, which the API server proxy rejects
	}
	// AbsPath (unlike Suffix) keeps the trailing slash, which the Spark UI needs
	req := r.cs.CoreV1().RESTClient().Get().AbsPath("/api/v1/namespaces/" + r.cfg.Namespace + "/services/" + svc + "/proxy/" + path)
	for k, vs := range parseQuery(rawQuery) {
		for _, v := range vs {
			req = req.Param(k, v)
		}
	}
	res := req.Do(ctx)
	var code int
	res.StatusCode(&code)
	raw, err := res.Raw()
	if err != nil && len(raw) == 0 {
		return err
	}
	// the API server rewrites absolute links in HTML to its own proxy path; undo that so links resolve under our /ui/ prefix
	raw = bytes.ReplaceAll(raw, []byte("/api/v1/namespaces/"+r.cfg.Namespace+"/services/"+strings.TrimPrefix(svc, "http:")+"/proxy"), nil)
	raw = bytes.ReplaceAll(raw, []byte("/api/v1/namespaces/"+r.cfg.Namespace+"/services/"+svc+"/proxy"), nil)
	ct := http.DetectContentType(raw)
	if m := mime.TypeByExtension(pathpkg.Ext(path)); m != "" {
		ct = m
	} else if path == "" || strings.HasSuffix(path, "/") {
		ct = "text/html; charset=utf-8"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if code != 0 {
		w.WriteHeader(code)
	}
	_, _ = w.Write(raw)
	return nil
}

func parseQuery(q string) url.Values { v, _ := url.ParseQuery(q); return v }
