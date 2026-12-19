package mcpserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jimmywuwu/dataplatform/internal/api"
)

func connect(t *testing.T, readOnly bool) (*mcp.ClientSession, func()) {
	t.Helper()
	st := api.NewStore()
	st.Seed()
	m := http.NewServeMux()
	(&api.Server{Store: st}).Routes(m)
	ts := httptest.NewServer(m)
	ctx := context.Background()
	ct, stt := mcp.NewInMemoryTransports()
	srv := New(&Client{BaseURL: ts.URL}, Options{ReadOnly: readOnly, PublicURL: "https://dp.example.com/"})
	if _, err := srv.Connect(ctx, stt, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cs, func() { cs.Close(); ts.Close() }
}

func call(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) (string, bool) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String(), res.IsError
}

func names(t *testing.T, cs *mcp.ClientSession) map[string]bool {
	t.Helper()
	l, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, x := range l.Tools {
		out[x.Name] = true
	}
	return out
}

func TestReadOnlyHidesWriteTools(t *testing.T) {
	cs, done := connect(t, true)
	defer done()
	n := names(t, cs)
	for _, w := range []string{"run_job", "stop_instance", "restart_instance", "trigger_savepoint"} {
		if n[w] {
			t.Fatalf("%s must not exist in read-only mode", w)
		}
	}
	if !n["list_jobs"] || !n["get_logs"] {
		t.Fatalf("read tools missing: %v", n)
	}
}

func TestOperateAJob(t *testing.T) {
	cs, done := connect(t, false)
	defer done()
	if out, bad := call(t, cs, "list_jobs", nil); bad || !strings.Contains(out, "daily-orders-agg") {
		t.Fatalf("list_jobs: %v %s", bad, out)
	}
	out, bad := call(t, cs, "run_job", map[string]any{"jobId": "job-0002"})
	if bad || !strings.Contains(out, "inst-") {
		t.Fatalf("run_job: %v %s", bad, out)
	}
	if out, bad := call(t, cs, "list_instances", map[string]any{"jobId": "job-0002", "state": "QUEUED"}); bad || !strings.Contains(out, "QUEUED") {
		t.Fatalf("list_instances: %v %s", bad, out)
	}
}

func TestAPIErrorsComeBackAsToolErrors(t *testing.T) {
	cs, done := connect(t, false)
	defer done()
	out, bad := call(t, cs, "get_instance", map[string]any{"instanceId": "inst-nope"})
	if !bad || !strings.Contains(out, "404") {
		t.Fatalf("want tool error with status, got bad=%v %q", bad, out)
	}
	if out, bad := call(t, cs, "get_ui_link", map[string]any{"instanceId": "inst-0152"}); !bad {
		t.Fatalf("sample instance has no live workload: %q", out)
	}
}

func TestLogsWithoutWorkload(t *testing.T) {
	cs, done := connect(t, false)
	defer done()
	out, bad := call(t, cs, "get_logs", map[string]any{"instanceId": "inst-0152", "source": "submit"})
	if bad || !strings.Contains(out, "no logs") {
		t.Fatalf("logs: %v %q", bad, out)
	}
}
