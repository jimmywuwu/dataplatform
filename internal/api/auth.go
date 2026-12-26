package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

// Protect rejects cross-site browser writes and, when token is set, everything but /healthz without it.
// The token is accepted as a bearer token (API and MCP clients) or as the password of basic auth (browsers, any user name).
func Protect(h http.Handler, token string) http.Handler {
	h = http.NewCrossOriginProtection().Handler(h)
	if token == "" {
		return h
	}
	want := sha256.Sum256([]byte(token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			_, got, _ = r.BasicAuth()
		}
		sum := sha256.Sum256([]byte(got))
		if r.URL.Path != "/healthz" && subtle.ConstantTimeCompare(sum[:], want[:]) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="dataplatform", charset="UTF-8"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
			return
		}
		h.ServeHTTP(w, r)
	})
}
