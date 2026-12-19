// Command mcp serves the platform's operations to other agents over MCP.
//
//	stdio (local agents, e.g. Claude Code):  dp-mcp
//	HTTP  (remote agents):                   dp-mcp -http :18090   (requires MCP_TOKEN)
package main

import (
	"context"
	"crypto/subtle"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jimmywuwu/dataplatform/internal/mcpserver"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	addr := flag.String("http", "", "serve streamable HTTP on this address instead of stdio (requires MCP_TOKEN)")
	readOnly := flag.Bool("read-only", env("MCP_READ_ONLY", "") == "true", "expose only read tools (no run / stop / restart / savepoint)")
	flag.Parse()

	api := env("DP_API_URL", "http://127.0.0.1:18080")
	c := &mcpserver.Client{BaseURL: api, Token: os.Getenv("DP_API_TOKEN")}
	opts := mcpserver.Options{ReadOnly: *readOnly, PublicURL: env("DP_PUBLIC_URL", api)}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if *addr == "" {
		// stdout carries the protocol; logs go to stderr
		log.SetOutput(os.Stderr)
		if err := mcpserver.New(c, opts).Run(ctx, &mcp.StdioTransport{}); err != nil {
			log.Fatal(err)
		}
		return
	}
	tok := os.Getenv("MCP_TOKEN")
	if len(tok) < 16 {
		log.Fatal("MCP_TOKEN (at least 16 characters) is required to serve over HTTP")
	}
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpserver.New(c, opts) }, nil)
	guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(tok)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="dataplatform-mcp"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
	mux := http.NewServeMux()
	mux.Handle("/mcp", guarded)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() { <-ctx.Done(); srv.Shutdown(context.Background()) }()
	log.Printf("MCP server on %s/mcp (api=%s, read-only=%v)", *addr, api, *readOnly)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
