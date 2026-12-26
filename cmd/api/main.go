package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata" // schedules need time zones on any base image

	"github.com/jimmywuwu/dataplatform/internal/api"
	"github.com/jimmywuwu/dataplatform/internal/k8s"
)

// newHandler wires the API. Background loops stop with ctx; wait blocks until the state is saved.
func newHandler(ctx context.Context) (h http.Handler, wait func()) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	store := api.NewStore()
	loaded := false
	statePath := os.Getenv("STATE_FILE")
	if statePath != "" {
		var err error
		if loaded, err = store.Load(statePath); err != nil {
			log.Fatalf("state: %v", err)
		}
	}
	if !loaded && os.Getenv("SEED") != "false" {
		store.Seed()
	}
	if img := os.Getenv("PYTHON_RUNTIME_IMAGE"); img != "" {
		api.SetPythonImage(img)
	}
	srv := &api.Server{Store: store}
	if ep := os.Getenv("S3_ENDPOINT"); ep != "" {
		bucket := os.Getenv("S3_BUCKET")
		if bucket == "" {
			bucket = "spark-artifacts"
		}
		fs, err := api.NewS3Store(ep, os.Getenv("S3_ACCESS_KEY"), os.Getenv("S3_SECRET_KEY"), bucket, os.Getenv("S3_USE_SSL") == "true")
		if err != nil {
			log.Fatalf("object storage: %v", err)
		}
		srv.Files = fs
		log.Printf("artifact storage: s3://%s via %s", bucket, ep)
	}
	if os.Getenv("K8S_ENABLED") == "true" {
		cfg := k8s.Config{Namespace: os.Getenv("K8S_NAMESPACE"), S3Endpoint: envOr("K8S_S3_ENDPOINT", "http://s3.dp-infra.svc.cluster.local:9000")}
		runner, err := k8s.New(ctx, cfg, os.Getenv("K8S_CONTEXT"), os.Getenv("S3_ACCESS_KEY"), os.Getenv("S3_SECRET_KEY"))
		if err != nil {
			log.Fatalf("kubernetes: %v", err)
		}
		store.SetRunner(runner)
		go store.RunReconciler(ctx, runner, 2*time.Second)
		log.Printf("kubernetes runner enabled (namespace %q)", cfg.Namespace)
	}
	srv.Routes(mux)
	if dir := os.Getenv("WEB_DIR"); dir != "" {
		mux.Handle("/", http.FileServer(http.Dir(dir)))
	}
	go store.RunScheduler(ctx, 10*time.Second)
	var wg sync.WaitGroup
	if statePath != "" {
		wg.Go(func() { store.RunPersister(ctx, statePath, time.Second) })
	}
	token := os.Getenv("API_TOKEN")
	if token == "" {
		log.Print("API_TOKEN is not set: the API is open to anyone who can reach it")
	}
	return api.Protect(mux, token), wg.Wait
}

func main() {
	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}
	log.Printf("platform-api listening on %s", addr)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	h, wait := newHandler(ctx)
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
	wait()
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
