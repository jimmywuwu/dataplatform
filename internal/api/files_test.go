package api

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"
)

type memStore struct{ m map[string][]byte }

func (f *memStore) Bucket() string { return "b" }

func (f *memStore) List(_ context.Context, prefix string) ([]FileInfo, error) {
	var out []FileInfo
	for k, v := range f.m {
		if strings.HasPrefix(k, prefix) {
			out = append(out, FileInfo{Key: k, Size: int64(len(v)), LastModified: time.Now(), URI: "s3://b/" + k})
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Key < out[b].Key })
	return out, nil
}
func (f *memStore) Exists(_ context.Context, k string) (bool, error) { _, ok := f.m[k]; return ok, nil }
func (f *memStore) Put(_ context.Context, k string, r io.Reader, _ int64) error {
	b, _ := io.ReadAll(r)
	f.m[k] = b
	return nil
}
func (f *memStore) Get(_ context.Context, k string) (io.ReadCloser, error) {
	b, ok := f.m[k]
	if !ok {
		return nil, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (f *memStore) Delete(_ context.Context, k string) error { delete(f.m, k); return nil }

func filesMux(fs ObjectStore) *http.ServeMux {
	m := http.NewServeMux()
	(&Server{Store: NewStore(), Files: fs}).Routes(m)
	return m
}

func upload(m *http.ServeMux, query, folder, name, content string) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	_ = w.WriteField("folder", folder)
	fw, _ := w.CreateFormFile("file", name)
	_, _ = fw.Write([]byte(content))
	_ = w.Close()
	req := httptest.NewRequest("POST", "/api/v1/files"+query, &buf)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, req)
	return rec
}

func TestUploadListDownloadDelete(t *testing.T) {
	fs := &memStore{m: map[string][]byte{}}
	m := filesMux(fs)
	if rec := upload(m, "", "jars", "app.jar", "JARDATA"); rec.Code != 201 {
		t.Fatalf("upload: %d %s", rec.Code, rec.Body)
	}
	if string(fs.m["jars/app.jar"]) != "JARDATA" {
		t.Fatal("content not stored under jars/app.jar")
	}
	if rec := upload(m, "", "jars", "app.jar", "NEW"); rec.Code != 409 {
		t.Fatalf("duplicate should conflict, got %d", rec.Code)
	}
	if rec := upload(m, "?overwrite=true", "jars", "app.jar", "NEW"); rec.Code != 201 || string(fs.m["jars/app.jar"]) != "NEW" {
		t.Fatalf("overwrite failed: %d", rec.Code)
	}
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/files/content?key=jars/app.jar", nil))
	if rec.Body.String() != "NEW" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("download wrong: %q", rec.Body)
	}
	rec = httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("DELETE", "/api/v1/files?key=jars/app.jar", nil))
	if rec.Code != 204 || len(fs.m) != 0 {
		t.Fatalf("delete: %d", rec.Code)
	}
}

func TestPathTraversalRejected(t *testing.T) {
	fs := &memStore{m: map[string][]byte{}}
	m := filesMux(fs)
	if rec := upload(m, "", "../../etc", "x.jar", "x"); rec.Code != 400 {
		t.Fatalf("traversal folder should be 400, got %d", rec.Code)
	}
	if rec := upload(m, "", "", "../../evil.jar", "x"); rec.Code != 201 || fs.m["evil.jar"] == nil {
		t.Fatalf("name should be reduced to its base, got %d keys=%v", rec.Code, fs.m)
	}
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("DELETE", "/api/v1/files?key=../secret", nil))
	if rec.Code != 400 {
		t.Fatalf("delete traversal should be 400, got %d", rec.Code)
	}
}

func TestStorageNotConfigured(t *testing.T) {
	rec := httptest.NewRecorder()
	filesMux(nil).ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/files", nil))
	if rec.Code != 503 {
		t.Fatalf("want 503, got %d", rec.Code)
	}
}
