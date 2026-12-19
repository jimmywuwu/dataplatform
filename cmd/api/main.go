package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/jimmywuwu/dataplatform/internal/api"
	"github.com/jimmywuwu/dataplatform/internal/k8s"
)

func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	store := api.NewStore()
	if os.Getenv("SEED") != "false" {
		store.Seed()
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
		runner, err := k8s.New(context.Background(), cfg, os.Getenv("K8S_CONTEXT"), os.Getenv("S3_ACCESS_KEY"), os.Getenv("S3_SECRET_KEY"))
		if err != nil {
			log.Fatalf("kubernetes: %v", err)
		}
		store.SetRunner(runner)
		go store.RunReconciler(context.Background(), runner, 2*time.Second)
		log.Printf("kubernetes runner enabled (namespace %q)", cfg.Namespace)
	}
	srv.Routes(mux)
	return mux
}

func main() {
	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}
	log.Printf("platform-api listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, newMux()))
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
