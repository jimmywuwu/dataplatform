package k8s

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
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
	if _, err := cli.Get(ctx, sec.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
		_, err = cli.Create(ctx, sec, metav1.CreateOptions{})
		return err
	} else if err != nil {
		return err
	}
	_, err := cli.Update(ctx, sec, metav1.UpdateOptions{})
	return err
}

func gvrFor(i api.Instance) schema.GroupVersionResource {
	if i.Engine == "flink" {
		return flinkGVR
	}
	return sparkGVR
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
	if i.Engine == "flink" {
		obj, err = FlinkApp(r.cfg, ref, i, v)
	} else {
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
	st, msg := MapSpark(status)
	return api.Observation{State: st, Message: msg}, nil
}

// Logs returns the tail of the driver / job manager log (or the artifact downloader's log while it is still starting).
func (r *Runner) Logs(ctx context.Context, i api.Instance, tail int) (string, error) {
	sel := "sparkoperator.k8s.io/app-name=" + i.K8sRef + ",spark-role=driver"
	container := "spark-kubernetes-driver"
	if i.Engine == "flink" {
		sel, container = "app="+i.K8sRef+",component=jobmanager", "flink-main-container"
	}
	pods, err := r.cs.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return "", err
	}
	if len(pods.Items) == 0 {
		return "", fmt.Errorf("no pod yet")
	}
	pod := pods.Items[0]
	t := int64(tail)
	for _, c := range []string{container, "fetch-artifact"} {
		rc, err := r.cs.CoreV1().Pods(r.cfg.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: c, TailLines: &t}).Stream(ctx)
		if err != nil {
			continue
		}
		defer rc.Close()
		b, _ := io.ReadAll(io.LimitReader(rc, 1<<20))
		out := string(b)
		if c != container {
			out = "[artifact download]\n" + out
		}
		return strings.TrimRight(out, "\n"), nil
	}
	return "", fmt.Errorf("pod %s (%s) has no readable container log yet", pod.Name, pod.Status.Phase)
}
