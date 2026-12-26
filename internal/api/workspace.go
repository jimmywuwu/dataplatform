package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"
)

type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return e.msg }
func invalid(m string) error      { return &apiError{http.StatusBadRequest, m} }
func conflict(m string) error     { return &apiError{http.StatusConflict, m} }

// ---------- model ----------

type Folder struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	ParentID  string    `json:"parentId"`
	CreatedAt time.Time `json:"createdAt"`
}

type SparkSpec struct {
	DriverCores       int    `json:"driverCores"`
	DriverMemory      string `json:"driverMemory"`
	ExecutorInstances int    `json:"executorInstances"`
	ExecutorCores     int    `json:"executorCores"`
	ExecutorMemory    string `json:"executorMemory"`
}

type FlinkSpec struct {
	Parallelism       int    `json:"parallelism"`
	TaskSlots         int    `json:"taskSlots"`
	JobManagerMemory  string `json:"jobManagerMemory"`
	TaskManagerMemory string `json:"taskManagerMemory"`
	UpgradeMode       string `json:"upgradeMode"` // stateless | last-state | savepoint
}

// PythonSpec sizes a python-batch job: one pod running `python <artifact> <args>`.
type PythonSpec struct {
	CPU            int    `json:"cpu"`
	Memory         string `json:"memory"`
	TimeoutMinutes int    `json:"timeoutMinutes"` // the pod is killed after this long (0 = platform default)
}

type JobConfig struct {
	EngineVersion string            `json:"engineVersion"`
	ArtifactURI   string            `json:"artifactUri"`
	MainClass     string            `json:"mainClass"`
	Args          []string          `json:"args"`
	Conf          map[string]string `json:"conf"`
	Spark         *SparkSpec        `json:"spark,omitempty"`
	Flink         *FlinkSpec        `json:"flink,omitempty"`
	Python        *PythonSpec       `json:"python,omitempty"`
	Secrets       []string          `json:"secrets,omitempty"` // python only: Kubernetes secrets whose keys become environment variables
}

type JobVersion struct {
	Version   int       `json:"version"`
	Config    JobConfig `json:"config"`
	Comment   string    `json:"comment"`
	CreatedAt time.Time `json:"createdAt"`
}

type EngineVersion struct {
	Engine  string `json:"engine"`
	Version string `json:"version"` // what users pick, e.g. 1.20
	Image   string `json:"image"`   // pinned to a patch release
	Patch   string `json:"patch"`   // exact release inside the image
}

// SetPythonImage points the python engine at another registry's copy of the runtime image.
func SetPythonImage(image string) {
	for i := range Engines {
		if Engines[i].Engine == "python" {
			Engines[i].Image = image
		}
	}
}

// Engines is the allow-list of engine versions (and the images they map to). Only versions verified on the cluster are listed.
var Engines = []EngineVersion{
	{"spark", "3.5.5", "apache/spark:3.5.5", "3.5.5"},
	{"flink", "1.20", "flink:1.20.6", "1.20.6"},
	// built from deploy/python-runtime (python 3.12 + duckdb with httpfs preinstalled + boto3)
	{"python", "3.12", "dataplatform/python-runtime:3.12-1", "3.12"},
}

// jobTypesMsg names the job types the platform accepts.
const jobTypesMsg = "type must be spark-batch, flink-streaming, flink-batch or python-batch"

var envKeyRe = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,63}$`)

// secretNameRe limits jobs to secrets made for jobs: without the prefix a job could read the platform's own credentials.
var secretNameRe = regexp.MustCompile(`^job-[a-z0-9]([-a-z0-9]{0,57}[a-z0-9])?$`)

// reservedEnv are environment variables the platform sets on python jobs.
func reservedEnv(k string) bool {
	return strings.HasPrefix(k, "AWS_") || strings.HasPrefix(k, "DP_") || k == "S3_ENDPOINT"
}

var memRe = regexp.MustCompile(`^[1-9][0-9]*[mg]$`)

func jobEngine(t string) string {
	switch t {
	case "spark-batch":
		return "spark"
	case "flink-streaming", "flink-batch":
		return "flink"
	case "python-batch":
		return "python"
	}
	return ""
}

// ---------- validation ----------

func validName(n string) (string, error) {
	n = strings.TrimSpace(n)
	if n == "" || len(n) > 64 || strings.ContainsAny(n, "/\\\x00\r\n") {
		return "", invalid("name must be 1-64 characters and must not contain / or \\")
	}
	return n, nil
}

func normalizeConfig(jobType string, c JobConfig) (JobConfig, error) {
	eng := jobEngine(jobType)
	okVer := false
	for _, e := range Engines {
		if e.Engine == eng && e.Version == c.EngineVersion {
			okVer = true
		}
	}
	if !okVer {
		return c, invalid(fmt.Sprintf("engineVersion %q is not available for %s", c.EngineVersion, jobType))
	}
	if !strings.HasPrefix(c.ArtifactURI, "s3://") || len(c.ArtifactURI) <= len("s3://") {
		return c, invalid("artifactUri must be an s3:// path (upload it on the Files page)")
	}
	if eng == "python" && !strings.HasSuffix(c.ArtifactURI, ".py") && !strings.HasSuffix(c.ArtifactURI, ".pyz") {
		return c, invalid("a python job runs a .py file or a .pyz zipapp")
	}
	if eng != "python" && strings.HasSuffix(c.ArtifactURI, ".jar") && strings.TrimSpace(c.MainClass) == "" {
		return c, invalid("mainClass is required for a jar")
	}
	c.MainClass = strings.TrimSpace(c.MainClass)
	if len(c.Args) > 100 {
		return c, invalid("at most 100 arguments")
	}
	if c.Args == nil {
		c.Args = []string{}
	}
	for k := range c.Conf {
		if eng == "python" {
			// for python jobs conf entries become environment variables of the pod
			if !envKeyRe.MatchString(k) {
				return c, invalid(fmt.Sprintf("conf %q: python jobs take environment variables (A-Z, 0-9, _)", k))
			}
			if reservedEnv(k) {
				return c, invalid(fmt.Sprintf("conf %q is managed by the platform", k))
			}
			continue
		}
		if strings.HasPrefix(k, "spark.kubernetes.") || strings.HasPrefix(k, "kubernetes.") || k == "spark.master" {
			return c, invalid(fmt.Sprintf("conf %q is managed by the platform", k))
		}
		if strings.TrimSpace(k) == "" {
			return c, invalid("conf keys must not be empty")
		}
	}
	if c.Conf == nil {
		c.Conf = map[string]string{}
	}
	if eng != "python" && len(c.Secrets) > 0 {
		return c, invalid("secrets are only supported for python jobs")
	}
	if len(c.Secrets) > 10 {
		return c, invalid("at most 10 secrets")
	}
	for _, n := range c.Secrets {
		if !secretNameRe.MatchString(n) {
			return c, invalid(fmt.Sprintf("secret %q: give the name of a Kubernetes secret that starts with job- (never the value)", n))
		}
	}
	if eng == "python" {
		py := c.Python
		if py == nil {
			py = &PythonSpec{CPU: 1, Memory: "1g", TimeoutMinutes: 60}
		}
		if py.CPU < 1 || py.CPU > 8 {
			return c, invalid("cpu must be between 1 and 8")
		}
		if !memRe.MatchString(py.Memory) {
			return c, invalid("memory must look like 512m or 2g")
		}
		if py.TimeoutMinutes == 0 {
			py.TimeoutMinutes = 60
		}
		if py.TimeoutMinutes < 1 || py.TimeoutMinutes > 24*60 {
			return c, invalid("timeoutMinutes must be between 1 and 1440")
		}
		c.MainClass = ""
		c.Python, c.Spark, c.Flink = py, nil, nil
		return c, nil
	}
	if eng == "spark" {
		sp := c.Spark
		if sp == nil {
			sp = &SparkSpec{DriverCores: 1, DriverMemory: "1g", ExecutorInstances: 2, ExecutorCores: 1, ExecutorMemory: "1g"}
		}
		if sp.DriverCores < 1 || sp.DriverCores > 8 || sp.ExecutorCores < 1 || sp.ExecutorCores > 8 {
			return c, invalid("cores must be between 1 and 8")
		}
		if sp.ExecutorInstances < 1 || sp.ExecutorInstances > 20 {
			return c, invalid("executorInstances must be between 1 and 20")
		}
		if !memRe.MatchString(sp.DriverMemory) || !memRe.MatchString(sp.ExecutorMemory) {
			return c, invalid("memory must look like 512m or 2g")
		}
		c.Spark, c.Flink, c.Python = sp, nil, nil
	} else {
		fl := c.Flink
		if fl == nil {
			fl = &FlinkSpec{Parallelism: 2, TaskSlots: 2, JobManagerMemory: "1g", TaskManagerMemory: "1g", UpgradeMode: "stateless"}
		}
		if fl.Parallelism < 1 || fl.Parallelism > 32 || fl.TaskSlots < 1 || fl.TaskSlots > 16 {
			return c, invalid("parallelism must be 1-32 and taskSlots 1-16")
		}
		if !memRe.MatchString(fl.JobManagerMemory) || !memRe.MatchString(fl.TaskManagerMemory) {
			return c, invalid("memory must look like 512m or 2g")
		}
		switch fl.UpgradeMode {
		case "stateless", "last-state", "savepoint":
		default:
			return c, invalid("upgradeMode must be stateless, last-state or savepoint")
		}
		c.Flink, c.Spark, c.Python = fl, nil, nil
	}
	return c, nil
}

// ---------- store ----------

func (s *Store) siblingNameTaken(folderID, name, exceptJob, exceptFolder string) bool {
	for _, j := range s.jobs {
		if j.FolderID == folderID && j.ID != exceptJob && strings.EqualFold(j.Name, name) {
			return true
		}
	}
	for _, f := range s.folders {
		if f.ParentID == folderID && f.ID != exceptFolder && strings.EqualFold(f.Name, name) {
			return true
		}
	}
	return false
}

func (s *Store) ListFolders() []Folder {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Folder, 0, len(s.folders))
	for _, f := range s.folders {
		out = append(out, *f)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	return out
}

func (s *Store) CreateFolder(name, parentID string) (Folder, error) {
	name, err := validName(name)
	if err != nil {
		return Folder{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if parentID != "" && s.folders[parentID] == nil {
		return Folder{}, invalid("parent folder does not exist")
	}
	if s.siblingNameTaken(parentID, name, "", "") {
		return Folder{}, conflict("a folder or job with this name already exists here")
	}
	s.nextFolder++
	f := &Folder{ID: fmt.Sprintf("folder-%04d", s.nextFolder), Name: name, ParentID: parentID, CreatedAt: s.now()}
	s.folders[f.ID] = f
	return *f, nil
}

func (s *Store) RenameFolder(id, name string) (Folder, error) {
	name, err := validName(name)
	if err != nil {
		return Folder{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.folders[id]
	if f == nil {
		return Folder{}, ErrNotFound
	}
	if s.siblingNameTaken(f.ParentID, name, "", id) {
		return Folder{}, conflict("a folder or job with this name already exists here")
	}
	f.Name = name
	return *f, nil
}

func (s *Store) DeleteFolder(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.folders[id] == nil {
		return ErrNotFound
	}
	for _, f := range s.folders {
		if f.ParentID == id {
			return conflict("folder is not empty (contains a folder)")
		}
	}
	for _, j := range s.jobs {
		if j.FolderID == id {
			return conflict("folder is not empty (contains a job)")
		}
	}
	delete(s.folders, id)
	return nil
}

func (s *Store) CreateJob(j Job) (Job, error) {
	name, err := validName(j.Name)
	if err != nil {
		return Job{}, err
	}
	if jobEngine(j.Type) == "" {
		return Job{}, invalid(jobTypesMsg)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if j.FolderID != "" && s.folders[j.FolderID] == nil {
		return Job{}, invalid("folder does not exist")
	}
	if s.siblingNameTaken(j.FolderID, name, "", "") {
		return Job{}, conflict("a folder or job with this name already exists here")
	}
	s.nextJob++
	j.Name, j.ID, j.LatestVersion, j.CreatedAt = name, fmt.Sprintf("job-%04d", s.nextJob), 0, s.now()
	j.Schedule, j.Timezone, j.NextRunAt = "", "", nil // set through PATCH, which validates it
	if j.Owner == "" {
		j.Owner = "jimmy"
	}
	s.jobs[j.ID] = &j
	return j, nil
}

func (s *Store) hasActive(jobID string) bool {
	for _, i := range s.instances {
		if i.JobID == jobID {
			switch i.State {
			case StateRunning, StateQueued, StateSubmitted, StateUpgrading:
				return true
			}
		}
	}
	return false
}

type JobPatch struct {
	Name        *string `json:"name"`
	Description *string `json:"description"`
	FolderID    *string `json:"folderId"`
	Type        *string `json:"type"`
	Schedule    *string `json:"schedule"` // "" switches the schedule off
	Timezone    *string `json:"timezone"`
}

func (s *Store) UpdateJob(id string, p JobPatch) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if j == nil {
		return Job{}, ErrNotFound
	}
	name, folder := j.Name, j.FolderID
	if p.Name != nil {
		n, err := validName(*p.Name)
		if err != nil {
			return Job{}, err
		}
		name = n
	}
	if p.FolderID != nil {
		if *p.FolderID != "" && s.folders[*p.FolderID] == nil {
			return Job{}, invalid("folder does not exist")
		}
		folder = *p.FolderID
	}
	if (name != j.Name || folder != j.FolderID) && s.siblingNameTaken(folder, name, id, "") {
		return Job{}, conflict("a folder or job with this name already exists here")
	}
	if p.Schedule != nil || p.Timezone != nil || p.Type != nil {
		typ, expr, tz := j.Type, j.Schedule, j.Timezone
		if p.Type != nil {
			typ = *p.Type
		}
		if p.Schedule != nil {
			expr = *p.Schedule
		}
		if p.Timezone != nil {
			tz = *p.Timezone
		}
		if typ == "flink-streaming" && strings.TrimSpace(expr) != "" {
			return Job{}, invalid("a streaming job runs until it is stopped and cannot have a schedule")
		}
		if p.Schedule != nil || p.Timezone != nil {
			if err := s.setSchedule(j, expr, tz); err != nil {
				return Job{}, err
			}
		}
	}
	if p.Type != nil && *p.Type != j.Type {
		if jobEngine(*p.Type) == "" {
			return Job{}, invalid(jobTypesMsg)
		}
		if s.hasActive(id) {
			return Job{}, conflict("cannot change the type while an instance is active")
		}
		if jobEngine(*p.Type) != jobEngine(j.Type) {
			// A different engine needs a new configuration; keep old versions as history but require re-saving.
			s.needsConfig[id] = true
		}
		j.Type = *p.Type
	}
	j.Name, j.FolderID = name, folder
	if p.Description != nil {
		j.Description = *p.Description
	}
	return *j, nil
}

func (s *Store) DeleteJob(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs[id] == nil {
		return ErrNotFound
	}
	if s.hasActive(id) {
		return conflict("job has an active instance; stop it first")
	}
	delete(s.jobs, id)
	delete(s.versions, id)
	delete(s.needsConfig, id)
	return nil
}

func (s *Store) SetConfig(id string, c JobConfig, comment string) (JobVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if j == nil {
		return JobVersion{}, ErrNotFound
	}
	c, err := normalizeConfig(j.Type, c)
	if err != nil {
		return JobVersion{}, err
	}
	j.LatestVersion++
	v := JobVersion{Version: j.LatestVersion, Config: c, Comment: strings.TrimSpace(comment), CreatedAt: s.now()}
	s.versions[id] = append(s.versions[id], v)
	delete(s.needsConfig, id)
	return v, nil
}

func (s *Store) Versions(id string) ([]JobVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs[id] == nil {
		return nil, ErrNotFound
	}
	out := append([]JobVersion{}, s.versions[id]...)
	sort.Slice(out, func(a, b int) bool { return out[a].Version > out[b].Version })
	return out, nil
}

// ---------- http ----------

func (s *Server) workspaceRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/engines", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, Engines) })
	mux.HandleFunc("GET /api/v1/folders", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.Store.ListFolders()) })
	mux.HandleFunc("POST /api/v1/folders", func(w http.ResponseWriter, r *http.Request) {
		var b struct{ Name, ParentID string }
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			writeErr(w, invalid("invalid JSON"))
			return
		}
		f, err := s.Store.CreateFolder(b.Name, b.ParentID)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 201, f)
	})
	mux.HandleFunc("PATCH /api/v1/folders/{id}", func(w http.ResponseWriter, r *http.Request) {
		var b struct{ Name string }
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			writeErr(w, invalid("invalid JSON"))
			return
		}
		f, err := s.Store.RenameFolder(r.PathValue("id"), b.Name)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, f)
	})
	mux.HandleFunc("DELETE /api/v1/folders/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Store.DeleteFolder(r.PathValue("id")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		j, err := s.Store.GetJob(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		vs, _ := s.Store.Versions(j.ID)
		var cur *JobVersion
		if len(vs) > 0 && !s.Store.NeedsConfig(j.ID) {
			cur = &vs[0]
		}
		writeJSON(w, 200, map[string]any{"job": j, "current": cur, "versions": vs})
	})
	mux.HandleFunc("PATCH /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		var p JobPatch
		if json.NewDecoder(r.Body).Decode(&p) != nil {
			writeErr(w, invalid("invalid JSON"))
			return
		}
		j, err := s.Store.UpdateJob(r.PathValue("id"), p)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, j)
	})
	mux.HandleFunc("DELETE /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Store.DeleteJob(r.PathValue("id")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("PUT /api/v1/jobs/{id}/config", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			JobConfig
			Comment string `json:"comment"`
		}
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			writeErr(w, invalid("invalid JSON"))
			return
		}
		v, err := s.Store.SetConfig(r.PathValue("id"), b.JobConfig, b.Comment)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, v)
	})
}
