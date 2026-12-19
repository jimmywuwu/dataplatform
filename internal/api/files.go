package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"time"
)

// FileInfo describes one object in the artifact bucket.
type FileInfo struct {
	Key          string    `json:"key"`
	Size         int64     `json:"size"`
	LastModified time.Time `json:"lastModified"`
	URI          string    `json:"uri"` // s3://bucket/key
}

// ObjectStore is the S3-compatible storage used for job artifacts (jars, PySpark files, SQL).
type ObjectStore interface {
	Bucket() string
	List(ctx context.Context, prefix string) ([]FileInfo, error)
	Exists(ctx context.Context, key string) (bool, error)
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
}

const maxUpload = 1 << 30 // 1 GiB

var errBadKey = errors.New("invalid file name or folder")

// cleanKey builds an object key from an optional folder and a file name, rejecting traversal.
func cleanKey(folder, name string) (string, error) {
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	if name == "." || name == "/" || name == "" {
		return "", errBadKey
	}
	folder = strings.Trim(strings.ReplaceAll(folder, "\\", "/"), "/")
	key := name
	if folder != "" {
		key = folder + "/" + name
	}
	if strings.Contains(key, "..") || strings.HasPrefix(key, "/") || len(key) > 512 || strings.ContainsAny(key, "\x00\r\n") {
		return "", errBadKey
	}
	return path.Clean(key), nil
}

func (s *Server) filesRoutes(mux *http.ServeMux) {
	need := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if s.Files == nil {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "object storage is not configured (set S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY)"})
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("GET /api/v1/files", need(func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Files.List(r.Context(), r.URL.Query().Get("prefix"))
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		if out == nil {
			out = []FileInfo{}
		}
		writeJSON(w, http.StatusOK, out)
	}))

	// Multipart upload, streamed to storage. Send the optional "folder" field before "file".
	mux.HandleFunc("POST /api/v1/files", need(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxUpload+(1<<20))
		mr, err := r.MultipartReader()
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected multipart/form-data"})
			return
		}
		overwrite := r.URL.Query().Get("overwrite") == "true"
		folder := ""
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing file part"})
				return
			}
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if part.FormName() == "folder" {
				b, _ := io.ReadAll(io.LimitReader(part, 1024))
				folder = string(b)
				continue
			}
			if part.FormName() != "file" || part.FileName() == "" {
				continue
			}
			key, err := cleanKey(folder, part.FileName())
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if !overwrite {
				if ok, err := s.Files.Exists(r.Context(), key); err != nil {
					writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
					return
				} else if ok {
					writeJSON(w, http.StatusConflict, map[string]string{"error": "file already exists: " + key})
					return
				}
			}
			if err := s.Files.Put(r.Context(), key, part, -1); err != nil {
				code := http.StatusBadGateway
				var mbe *http.MaxBytesError
				if errors.As(err, &mbe) {
					code = http.StatusRequestEntityTooLarge
				}
				writeJSON(w, code, map[string]string{"error": err.Error()})
				return
			}
			files, _ := s.Files.List(r.Context(), key)
			for _, f := range files {
				if f.Key == key {
					writeJSON(w, http.StatusCreated, f)
					return
				}
			}
			writeJSON(w, http.StatusCreated, FileInfo{Key: key})
			return
		}
	}))

	mux.HandleFunc("DELETE /api/v1/files", need(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if k, err := cleanKey(path.Dir(key), path.Base(key)); err != nil || k != strings.Trim(key, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": errBadKey.Error()})
			return
		}
		if err := s.Files.Delete(r.Context(), key); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))

	mux.HandleFunc("GET /api/v1/files/content", need(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if k, err := cleanKey(path.Dir(key), path.Base(key)); err != nil || k != strings.Trim(key, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": errBadKey.Error()})
			return
		}
		rc, err := s.Files.Get(r.Context(), key)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		defer rc.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Disposition", `attachment; filename="`+strings.ReplaceAll(path.Base(key), `"`, "")+`"`)
		_, _ = io.Copy(w, rc)
	}))
}
