// Package mcpserver exposes the platform's operations to other agents over the Model Context Protocol.
// It is a thin client of the platform REST API, so it works against any deployment and inherits the API's
// validation and guardrails; it holds no state and no cluster credentials of its own.
package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Client talks to the platform REST API.
type Client struct {
	BaseURL string // e.g. http://127.0.0.1:18080
	Token   string // optional bearer token for the API
	HTTP    *http.Client
}

func (c *Client) do(ctx context.Context, method, path string, body any) (json.RawMessage, error) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, rd)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	res, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("platform API unreachable: %w", err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if res.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(b, &e) == nil && e.Error != "" {
			return nil, fmt.Errorf("%s (HTTP %d)", e.Error, res.StatusCode)
		}
		return nil, fmt.Errorf("HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(b)))
	}
	return b, nil
}

// Options configure the server.
type Options struct {
	ReadOnly  bool   // register only the read tools
	PublicURL string // base URL users open in a browser, used to build UI links (defaults to the API URL)
}

type result = mcp.CallToolResult

func text(raw json.RawMessage) *result {
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") != nil {
		pretty.Reset()
		pretty.Write(raw)
	}
	return &result{Content: []mcp.Content{&mcp.TextContent{Text: pretty.String()}}}
}

func fail(err error) (*result, any, error) {
	// a tool-level error is returned to the agent as content so it can read and react to it (e.g. a 409 explanation)
	return &result{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, nil, nil
}

func ok(raw json.RawMessage, err error) (*result, any, error) {
	if err != nil {
		return fail(err)
	}
	return text(raw), nil, nil
}

type noArgs struct{}
type jobArgs struct {
	JobID string `json:"jobId" jsonschema:"job id, e.g. job-0101"`
}
type instArgs struct {
	InstanceID string `json:"instanceId" jsonschema:"instance id, e.g. inst-0201"`
}
type listInstArgs struct {
	JobID  string `json:"jobId,omitempty" jsonschema:"only instances of this job"`
	State  string `json:"state,omitempty" jsonschema:"QUEUED, SUBMITTED, RUNNING, SUCCEEDED, FAILED, KILLED, SUSPENDED, UPGRADING"`
	Engine string `json:"engine,omitempty" jsonschema:"spark or flink"`
}
type logArgs struct {
	InstanceID string `json:"instanceId"`
	Source     string `json:"source,omitempty" jsonschema:"app (driver / job manager output, default) or submit (operator status, k8s events, artifact download)"`
}

func ptr[T any](v T) *T { return &v }

// New builds the MCP server.
func New(c *Client, o Options) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "dataplatform", Version: "0.1.0"}, &mcp.ServerOptions{
		Instructions: "Operate Spark and Flink jobs on the data platform. Start with list_jobs / list_instances. " +
			"A job has versioned config; run_job starts a new instance of the current version. Streaming Flink jobs run until stopped: " +
			"stop_instance suspends them (restart_instance resumes). Read get_logs(source=submit) when an instance is stuck before RUNNING and " +
			"get_logs(source=app) for runtime errors.",
	})
	ro := &mcp.ToolAnnotations{ReadOnlyHint: true}
	rw := &mcp.ToolAnnotations{DestructiveHint: ptr(false)}
	destructive := &mcp.ToolAnnotations{DestructiveHint: ptr(true)}

	mcp.AddTool(s, &mcp.Tool{Name: "list_jobs", Description: "List all jobs with type (spark-batch, flink-streaming, flink-batch), folder, owner and latest version.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*result, any, error) {
			return ok(c.do(ctx, "GET", "/api/v1/jobs", nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_job", Description: "Get one job with its current configuration (engine version, artifact, main class, args, resources) and its version history.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, a jobArgs) (*result, any, error) {
			return ok(c.do(ctx, "GET", "/api/v1/jobs/"+url.PathEscape(a.JobID), nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "list_instances", Description: "List run instances, newest first, optionally filtered by job, state or engine. State RUNNING with message is the quickest health check.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, a listInstArgs) (*result, any, error) {
			q := url.Values{}
			for k, v := range map[string]string{"jobId": a.JobID, "state": a.State, "engine": a.Engine} {
				if v != "" {
					q.Set(k, v)
				}
			}
			return ok(c.do(ctx, "GET", "/api/v1/instances?"+q.Encode(), nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_instance", Description: "Get one instance: state, message, attempt, resources, last savepoint, and its event timeline.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, a instArgs) (*result, any, error) {
			return ok(c.do(ctx, "GET", "/api/v1/instances/"+url.PathEscape(a.InstanceID), nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_logs", Description: "Get the last 300 log lines of an instance. source=submit shows what happened before the job started (operator status, Kubernetes events, jar download); source=app shows driver / job manager output.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, a logArgs) (*result, any, error) {
			src := a.Source
			if src != "submit" {
				src = "app"
			}
			raw, err := c.do(ctx, "GET", "/api/v1/instances/"+url.PathEscape(a.InstanceID)+"/logs?source="+src, nil)
			if err != nil {
				return fail(err)
			}
			var l struct{ Logs, Note string }
			if json.Unmarshal(raw, &l) == nil {
				if l.Logs == "" {
					return &result{Content: []mcp.Content{&mcp.TextContent{Text: "(no logs) " + l.Note}}}, nil, nil
				}
				return &result{Content: []mcp.Content{&mcp.TextContent{Text: l.Logs}}}, nil, nil
			}
			return text(raw), nil, nil
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_ui_link", Description: "Get the browser link to the Spark UI or Flink dashboard of a RUNNING instance. The link opens through the platform and needs the platform to be reachable by the person.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, a instArgs) (*result, any, error) {
			raw, err := c.do(ctx, "GET", "/api/v1/instances/"+url.PathEscape(a.InstanceID), nil)
			if err != nil {
				return fail(err)
			}
			var d struct {
				Instance struct {
					State  string
					K8sRef string
					Engine string
				}
			}
			_ = json.Unmarshal(raw, &d)
			if d.Instance.K8sRef == "" {
				return fail(fmt.Errorf("instance %s has no live workload", a.InstanceID))
			}
			if d.Instance.State != "RUNNING" {
				return fail(fmt.Errorf("the %s UI is only available while the instance is RUNNING (state: %s)", d.Instance.Engine, d.Instance.State))
			}
			base := o.PublicURL
			if base == "" {
				base = c.BaseURL
			}
			return &result{Content: []mcp.Content{&mcp.TextContent{Text: strings.TrimRight(base, "/") + "/api/v1/instances/" + url.PathEscape(a.InstanceID) + "/ui/"}}}, nil, nil
		})
	mcp.AddTool(s, &mcp.Tool{Name: "list_engines", Description: "List the Spark and Flink versions jobs may use.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*result, any, error) {
			return ok(c.do(ctx, "GET", "/api/v1/engines", nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "list_files", Description: "List the artifacts (jars, python files) uploaded to the platform's S3 space.", Annotations: ro},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*result, any, error) {
			return ok(c.do(ctx, "GET", "/api/v1/files", nil))
		})

	if o.ReadOnly {
		return s
	}
	mcp.AddTool(s, &mcp.Tool{Name: "run_job", Description: "Start a new instance of a job using its current saved configuration. Fails if the job has no saved config or its artifact is missing.", Annotations: rw},
		func(ctx context.Context, _ *mcp.CallToolRequest, a jobArgs) (*result, any, error) {
			return ok(c.do(ctx, "POST", "/api/v1/jobs/"+url.PathEscape(a.JobID)+"/instances", nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "stop_instance", Description: "Stop an instance. A Spark instance is killed; a running Flink job is suspended (its state is kept and restart_instance resumes it).", Annotations: destructive},
		func(ctx context.Context, _ *mcp.CallToolRequest, a instArgs) (*result, any, error) {
			return ok(c.do(ctx, "POST", "/api/v1/instances/"+url.PathEscape(a.InstanceID)+"/stop", nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "restart_instance", Description: "Re-run a finished or killed instance, or resume a suspended Flink job.", Annotations: rw},
		func(ctx context.Context, _ *mcp.CallToolRequest, a instArgs) (*result, any, error) {
			return ok(c.do(ctx, "POST", "/api/v1/instances/"+url.PathEscape(a.InstanceID)+"/restart", nil))
		})
	mcp.AddTool(s, &mcp.Tool{Name: "trigger_savepoint", Description: "Trigger a savepoint of a RUNNING Flink job (the job needs upgradeMode savepoint or last-state). The location appears on the instance as `savepoint` shortly after.", Annotations: rw},
		func(ctx context.Context, _ *mcp.CallToolRequest, a instArgs) (*result, any, error) {
			return ok(c.do(ctx, "POST", "/api/v1/instances/"+url.PathEscape(a.InstanceID)+"/savepoint", nil))
		})
	return s
}
