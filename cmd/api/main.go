package main

import (
	"log"
	"net/http"
	"os"

	"github.com/jimmywuwu/dataplatform/internal/api"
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
