package api

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

type fakeRunner struct {
	created, deleted, suspended, resumed, savepoints int
	obs                                              Observation
	obsErr                                           error
	createErr                                        error
}

func (f *fakeRunner) Create(context.Context, Instance, JobVersion, string) (string, error) {
	f.created++
	return "ref-" + string(rune('a'+f.created)), f.createErr
}
func (f *fakeRunner) Delete(context.Context, Instance) error    { f.deleted++; return nil }
func (f *fakeRunner) Suspend(context.Context, Instance) error   { f.suspended++; return nil }
func (f *fakeRunner) Resume(context.Context, Instance) error    { f.resumed++; return nil }
func (f *fakeRunner) Savepoint(context.Context, Instance) error { f.savepoints++; return nil }
func (f *fakeRunner) Observe(context.Context, Instance) (Observation, error) {
	return f.obs, f.obsErr
}
func (f *fakeRunner) Logs(context.Context, Instance, string, int) (string, error) { return "log", nil }
func (f *fakeRunner) ProxyUI(context.Context, Instance, string, string, http.ResponseWriter) error {
	return nil
}

func managedStore(t *testing.T, jobID string) (*Store, *fakeRunner, Instance) {
	t.Helper()
	s := NewStore()
	s.Seed()
	f := &fakeRunner{}
	s.SetRunner(f)
	i, err := s.Submit(jobID, "manual")
	if err != nil {
		t.Fatal(err)
	}
	return s, f, i
}

func state(s *Store, id string) Instance { i, _, _ := s.GetInstance(id); return i }

func TestSparkLifecycle(t *testing.T) {
	s, f, i := managedStore(t, "job-0002")
	ctx := context.Background()
	s.Reconcile(ctx, f)
	if got := state(s, i.ID); got.State != StateSubmitted || got.K8sRef == "" || f.created != 1 {
		t.Fatalf("after create: %+v created=%d", got, f.created)
	}
	f.obs = Observation{State: StateRunning}
	s.Reconcile(ctx, f)
	if state(s, i.ID).State != StateRunning {
		t.Fatal("should be running")
	}
	f.obs = Observation{State: StateSucceeded}
	s.Reconcile(ctx, f)
	got := state(s, i.ID)
	if got.Message != "" {
		t.Fatalf("stale message left behind: %q", got.Message)
	}
	if got.State != StateSucceeded || got.EndedAt == nil || got.CPU != 0 {
		t.Fatalf("should finish and release resources: %+v", got)
	}
	n := f.created
	s.Reconcile(ctx, f) // terminal instances are left alone
	if f.created != n {
		t.Fatal("terminal instance reconciled again")
	}
}

func TestFailureMessageAndCreateError(t *testing.T) {
	s, f, i := managedStore(t, "job-0002")
	f.createErr = errors.New("quota exceeded")
	s.Reconcile(context.Background(), f)
	got := state(s, i.ID)
	if got.State != StateFailed || got.Message == "" {
		t.Fatalf("create failure should fail the instance: %+v", got)
	}
}

func TestWorkloadDisappears(t *testing.T) {
	s, f, i := managedStore(t, "job-0002")
	ctx := context.Background()
	s.Reconcile(ctx, f)
	f.obsErr = ErrWorkloadGone
	s.Reconcile(ctx, f)
	if state(s, i.ID).State != StateFailed {
		t.Fatal("missing workload should fail the instance")
	}
}

func TestSparkStopDeletesWorkload(t *testing.T) {
	s, f, i := managedStore(t, "job-0002")
	ctx := context.Background()
	s.Reconcile(ctx, f)
	f.obs = Observation{State: StateRunning}
	s.Reconcile(ctx, f)
	if _, err := s.Stop(i.ID); err != nil {
		t.Fatal(err)
	}
	s.Reconcile(ctx, f)
	if f.deleted != 1 || state(s, i.ID).State != StateKilled {
		t.Fatalf("deleted=%d state=%s", f.deleted, state(s, i.ID).State)
	}
}

func TestFlinkSuspendResumeAndSavepoint(t *testing.T) {
	s, f, i := managedStore(t, "job-0001") // flink-streaming
	ctx := context.Background()
	s.Reconcile(ctx, f)
	f.obs = Observation{State: StateRunning}
	s.Reconcile(ctx, f)
	if _, err := s.Savepoint(i.ID); err != nil {
		t.Fatal(err)
	}
	f.obs = Observation{State: StateRunning, Savepoint: "s3://checkpoints/x/savepoints/sp-1"}
	s.Reconcile(ctx, f) // executes the action
	s.Reconcile(ctx, f) // observes the resulting savepoint
	if f.savepoints != 1 || state(s, i.ID).Savepoint == "" {
		t.Fatalf("savepoints=%d sp=%q", f.savepoints, state(s, i.ID).Savepoint)
	}
	if _, err := s.Stop(i.ID); err != nil {
		t.Fatal(err)
	}
	if state(s, i.ID).State != StateRunning {
		t.Fatal("flink stop must wait for the cluster before changing state")
	}
	f.obs = Observation{State: StateSuspended}
	s.Reconcile(ctx, f) // suspend
	s.Reconcile(ctx, f) // observe
	if f.suspended != 1 || state(s, i.ID).State != StateSuspended {
		t.Fatalf("suspended=%d state=%s", f.suspended, state(s, i.ID).State)
	}
	if _, err := s.Restart(i.ID); err != nil {
		t.Fatal(err)
	}
	f.obs = Observation{State: StateRunning}
	s.Reconcile(ctx, f) // resume
	s.Reconcile(ctx, f) // observe
	if f.resumed != 1 || f.created != 1 {
		t.Fatalf("resume should reuse the workload: resumed=%d created=%d", f.resumed, f.created)
	}
}

func TestRestartRecreatesFailedWorkload(t *testing.T) {
	s, f, i := managedStore(t, "job-0002")
	ctx := context.Background()
	s.Reconcile(ctx, f)
	f.obs = Observation{State: StateFailed, Message: "oom"}
	s.Reconcile(ctx, f)
	if _, err := s.Restart(i.ID); err != nil {
		t.Fatal(err)
	}
	f.obs = Observation{State: StateRunning}
	s.Reconcile(ctx, f)
	got := state(s, i.ID)
	if f.deleted != 1 || f.created != 2 || got.Attempt != 2 {
		t.Fatalf("deleted=%d created=%d attempt=%d", f.deleted, f.created, got.Attempt)
	}
}

func TestSampleInstancesAreNotReconciled(t *testing.T) {
	s := NewStore()
	s.Seed()
	f := &fakeRunner{}
	s.SetRunner(f)
	s.Reconcile(context.Background(), f)
	if f.created != 0 || state(s, "inst-0152").State != StateRunning {
		t.Fatal("seeded sample instances must be left untouched")
	}
}
