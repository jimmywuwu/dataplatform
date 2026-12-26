package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// ErrWorkloadGone is returned by a Runner when the cluster resource no longer exists.
var ErrWorkloadGone = errors.New("workload not found")

// Observation is the cluster's view of an instance.
type Observation struct {
	State     State
	Message   string
	Savepoint string
}

// Runner executes instances on a cluster. The store only records intent; the reconciler drives the Runner.
type Runner interface {
	Create(ctx context.Context, i Instance, v JobVersion, jobType string) (ref string, err error)
	Delete(ctx context.Context, i Instance) error
	Suspend(ctx context.Context, i Instance) error
	Resume(ctx context.Context, i Instance) error
	Savepoint(ctx context.Context, i Instance) error
	Observe(ctx context.Context, i Instance) (Observation, error)
	// Logs returns "submit" (artifact download, operator events) or "app" (driver / job manager) output.
	Logs(ctx context.Context, i Instance, source string, tail int) (string, error)
	// ProxyUI forwards a request to the engine web UI (Spark UI / Flink dashboard) of the instance.
	ProxyUI(ctx context.Context, i Instance, path, rawQuery string, w http.ResponseWriter) error
}

// SetRunner makes instances submitted from now on real (reconciled against the cluster).
func (s *Store) SetRunner(r Runner) {
	s.mu.Lock()
	s.runner = r
	s.mu.Unlock()
}

func (s *Store) Runner() Runner {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runner
}

func terminal(st State) bool { return st == StateSucceeded || st == StateFailed || st == StateKilled }

type work struct {
	inst    Instance
	ver     JobVersion
	jobType string
}

func (s *Store) snapshotWork() []work {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []work
	for _, i := range s.instances {
		if !i.managed || (terminal(i.State) && i.pending == "") {
			continue
		}
		var v JobVersion
		for _, x := range s.versions[i.JobID] {
			if x.Version == i.Version {
				v = x
			}
		}
		jt := ""
		if j := s.jobs[i.JobID]; j != nil {
			jt = j.Type
		}
		out = append(out, work{inst: *i, ver: v, jobType: jt})
	}
	return out
}

// apply mutates the live instance only if it is still in the state the reconciler looked at.
func (s *Store) apply(id string, from State, f func(*Instance)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := s.instances[id]; i != nil && i.State == from {
		f(i)
	}
}

func (s *Store) setState(i *Instance, st State, msg string) {
	if i.State != st {
		s.addEvent(i.ID, fmt.Sprintf("%s -> %s", i.State, st))
		i.State = st
		if terminal(st) {
			t := s.now()
			i.EndedAt, i.CPU, i.MemGiB = &t, 0, 0
		}
	}
	if msg != "" {
		i.Message = msg
	}
}

// Reconcile performs one pass: executes pending actions, creates missing workloads and mirrors cluster status.
func (s *Store) Reconcile(ctx context.Context, r Runner) {
	for _, w := range s.snapshotWork() {
		if ctx.Err() != nil {
			return
		}
		s.reconcileOne(ctx, r, w)
	}
}

func (s *Store) clearPending(id string, act string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := s.instances[id]; i != nil && i.pending == act {
		i.pending = ""
	}
}

func (s *Store) reconcileOne(ctx context.Context, r Runner, w work) {
	i := w.inst
	fail := func(msg string) {
		s.apply(i.ID, i.State, func(x *Instance) { s.setState(x, StateFailed, msg) })
	}
	switch i.pending {
	case "stop":
		var err error
		if i.K8sRef != "" {
			if i.Engine == "flink" && i.State != StateKilled {
				err = r.Suspend(ctx, i)
			} else {
				err = r.Delete(ctx, i)
			}
		}
		if err != nil && !errors.Is(err, ErrWorkloadGone) {
			s.clearPending(i.ID, "stop")
			s.apply(i.ID, i.State, func(x *Instance) { x.Message = "stop failed: " + err.Error() })
			return
		}
		s.clearPending(i.ID, "stop")
		return
	case "resume":
		if err := r.Resume(ctx, i); err != nil {
			s.clearPending(i.ID, "resume")
			fail("resume failed: " + err.Error())
			return
		}
		s.clearPending(i.ID, "resume")
		s.apply(i.ID, i.State, func(x *Instance) { x.Message = "resuming" })
		return
	case "savepoint":
		if err := r.Savepoint(ctx, i); err != nil {
			s.apply(i.ID, i.State, func(x *Instance) { x.Message = "savepoint failed: " + err.Error() })
		}
		s.clearPending(i.ID, "savepoint")
		return
	case "restart":
		if i.K8sRef != "" {
			if err := r.Delete(ctx, i); err != nil && !errors.Is(err, ErrWorkloadGone) {
				return // retry next pass
			}
		}
		s.mu.Lock()
		if x := s.instances[i.ID]; x != nil && x.pending == "restart" {
			x.pending, x.K8sRef, i.K8sRef = "", "", ""
		}
		s.mu.Unlock()
	}
	if i.State == StateQueued && i.K8sRef == "" {
		ref, err := r.Create(ctx, i, w.ver, w.jobType)
		if err != nil {
			fail("could not create workload: " + err.Error())
			return
		}
		s.apply(i.ID, i.State, func(x *Instance) {
			x.K8sRef = ref
			s.setState(x, StateSubmitted, "workload created, waiting for the cluster")
		})
		return
	}
	if i.K8sRef == "" || terminal(i.State) {
		return
	}
	obs, err := r.Observe(ctx, i)
	if errors.Is(err, ErrWorkloadGone) {
		fail("workload disappeared from the cluster")
		return
	}
	if err != nil {
		return // transient; try again next pass
	}
	s.apply(i.ID, i.State, func(x *Instance) {
		s.setState(x, obs.State, obs.Message)
		x.Message = obs.Message // the cluster's view replaces any stale note
		if obs.Savepoint != "" && obs.Savepoint != x.Savepoint {
			x.Savepoint = obs.Savepoint
			s.addEvent(x.ID, "savepoint "+obs.Savepoint)
		}
	})
}

// RunReconciler loops until ctx is cancelled.
func (s *Store) RunReconciler(ctx context.Context, r Runner, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.Reconcile(ctx, r)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ---- resource estimate (cores, GiB) used for the queue view ----

func memGiB(m string) int {
	if len(m) < 2 {
		return 1
	}
	n, _ := strconv.Atoi(m[:len(m)-1])
	if m[len(m)-1] == 'm' {
		return (n + 1023) / 1024
	}
	return n
}

func estimateResources(c JobConfig) (cpu, mem int) {
	if c.Spark != nil {
		sp := c.Spark
		return sp.DriverCores + sp.ExecutorInstances*sp.ExecutorCores, memGiB(sp.DriverMemory) + sp.ExecutorInstances*memGiB(sp.ExecutorMemory)
	}
	if py := c.Python; py != nil {
		return py.CPU, memGiB(py.Memory)
	}
	if fl := c.Flink; fl != nil {
		tms := (fl.Parallelism + fl.TaskSlots - 1) / fl.TaskSlots
		return 1 + tms, memGiB(fl.JobManagerMemory) + tms*memGiB(fl.TaskManagerMemory)
	}
	return 0, 0
}
