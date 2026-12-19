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
	(&api.Server{Store: store}).Routes(mux)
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
