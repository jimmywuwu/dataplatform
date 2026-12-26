package api

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("invalid state for this action")
)

type Store struct {
	mu          sync.Mutex
	jobs        map[string]*Job
	folders     map[string]*Folder
	versions    map[string][]JobVersion
	needsConfig map[string]bool
	nextFolder  int
	nextJob     int
	instances   map[string]*Instance
	events      map[string][]Event
	nextInst    int
	runner      Runner
	now         func() time.Time
}

func NewStore() *Store {
	return &Store{jobs: map[string]*Job{}, folders: map[string]*Folder{}, versions: map[string][]JobVersion{}, needsConfig: map[string]bool{}, nextJob: 100, instances: map[string]*Instance{}, events: map[string][]Event{}, nextInst: 200, now: time.Now}
}

func (s *Store) addEvent(id, msg string) {
	s.events[id] = append(s.events[id], Event{Time: s.now(), Message: msg})
}

func (s *Store) ListJobs() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, *j)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	return out
}

func (s *Store) GetJob(id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return *j, nil
}

// ListInstances returns newest first, optionally filtered by engine/state/job.
func (s *Store) ListInstances(engine, state, jobID string) []Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Instance{}
	for _, i := range s.instances {
		if (engine == "" || i.Engine == engine) && (state == "" || string(i.State) == state) && (jobID == "" || i.JobID == jobID) {
			out = append(out, *i)
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID > out[b].ID })
	return out
}

func (s *Store) GetInstance(id string) (Instance, []Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i, ok := s.instances[id]
	if !ok {
		return Instance{}, nil, ErrNotFound
	}
	return *i, append([]Event(nil), s.events[id]...), nil
}

// Submit creates a QUEUED instance of the job's latest version.
func (s *Store) Submit(jobID, trigger string) (Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[jobID]
	if !ok {
		return Instance{}, ErrNotFound
	}
	vs := s.versions[jobID]
	if len(vs) == 0 || s.needsConfig[jobID] {
		return Instance{}, invalid("job has no configuration yet; save its settings before running")
	}
	cur := vs[len(vs)-1]
	if trigger == "" {
		trigger = "manual"
	}
	s.nextInst++
	engine, mode := "spark", "batch"
	switch j.Type {
	case "flink-streaming":
		engine, mode = "flink", "streaming"
	case "flink-batch":
		engine = "flink"
	case "python-batch":
		engine = "python"
	}
	q := "batch"
	if mode == "streaming" {
		q = "stream"
	}
	cpu, mem := estimateResources(cur.Config)
	i := &Instance{ID: fmt.Sprintf("inst-%04d", s.nextInst), JobID: j.ID, JobName: j.Name, Engine: engine, Mode: mode,
		State: StateQueued, Version: cur.Version, Queue: q, Trigger: trigger, Attempt: 1, CPU: cpu, MemGiB: mem,
		StartedAt: s.now(), Message: "waiting for queue admission", managed: s.runner != nil}
	s.instances[i.ID] = i
	s.addEvent(i.ID, fmt.Sprintf("submitted by %s, version v%d", trigger, i.Version))
	return *i, nil
}

func (s *Store) Stop(id string) (Instance, error) {
	return s.transition(id, func(i *Instance) error {
		if i.State != StateRunning && i.State != StateQueued && i.State != StateSubmitted {
			return ErrConflict
		}
		// A running Flink workload is suspended by the reconciler (keeps its state); everything else is killed.
		if i.managed && i.Engine == "flink" && i.K8sRef != "" {
			i.pending, i.Message = "stop", "suspending..."
			s.addEvent(id, "stop requested (suspend)")
			return nil
		}
		t := s.now()
		i.State, i.CPU, i.MemGiB, i.EndedAt, i.Message = StateKilled, 0, 0, &t, "stopped by user"
		if i.managed {
			i.pending = "stop"
		}
		s.addEvent(id, "stopped by user")
		return nil
	})
}

func (s *Store) Restart(id string) (Instance, error) {
	return s.transition(id, func(i *Instance) error {
		switch i.State {
		case StateFailed, StateKilled, StateSucceeded, StateSuspended:
		default:
			return ErrConflict
		}
		wasSuspended := i.State == StateSuspended
		i.State, i.Attempt, i.EndedAt, i.Message = StateQueued, i.Attempt+1, nil, "waiting for queue admission"
		if i.managed {
			i.pending = "restart"
			if wasSuspended && i.Engine == "flink" && i.K8sRef != "" {
				i.pending = "resume"
			}
		}
		s.addEvent(id, fmt.Sprintf("re-submitted, attempt %d", i.Attempt))
		return nil
	})
}

func (s *Store) Savepoint(id string) (Instance, error) {
	return s.transition(id, func(i *Instance) error {
		if i.Engine != "flink" || i.State != StateRunning {
			return ErrConflict
		}
		if i.managed {
			i.pending = "savepoint"
			s.addEvent(id, "savepoint requested")
			return nil
		}
		i.Savepoint = "sp-" + s.now().Format("20060102-150405")
		s.addEvent(id, "savepoint "+i.Savepoint+" triggered")
		return nil
	})
}

func (s *Store) transition(id string, f func(*Instance) error) (Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i, ok := s.instances[id]
	if !ok {
		return Instance{}, ErrNotFound
	}
	if err := f(i); err != nil {
		return Instance{}, err
	}
	return *i, nil
}

func (s *Store) Queues() []Queue {
	s.mu.Lock()
	defer s.mu.Unlock()
	qs := map[string]*Queue{"batch": {Name: "batch", CPUQuota: 16, MemQuotaGiB: 32}, "stream": {Name: "stream", CPUQuota: 8, MemQuotaGiB: 16}}
	for _, i := range s.instances {
		q := qs[i.Queue]
		if q == nil {
			continue
		}
		switch i.State {
		case StateRunning, StateUpgrading:
			q.CPUUsed += i.CPU
			q.MemUsedGiB += i.MemGiB
		case StateQueued, StateSubmitted:
			q.Pending++
		}
	}
	return []Queue{*qs["batch"], *qs["stream"]}
}

// NeedsConfig reports that the job's engine changed and its settings must be saved again before running.
func (s *Store) NeedsConfig(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.needsConfig[id]
}
