// Package api implements the platform REST API (/api/v1).
// State is kept in memory and mirrored to a file (persist.go); the JSON contract is what the web UI codes against.
package api

import "time"

type State string

const (
	StateQueued    State = "QUEUED"
	StateSubmitted State = "SUBMITTED"
	StateRunning   State = "RUNNING"
	StateUpgrading State = "UPGRADING"
	StateSucceeded State = "SUCCEEDED"
	StateFailed    State = "FAILED"
	StateKilled    State = "KILLED"
	StateSuspended State = "SUSPENDED"
)

type Job struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Type          string    `json:"type"` // spark-batch | flink-streaming | flink-batch | python-batch
	Description   string    `json:"description"`
	FolderID      string    `json:"folderId"` // "" = workspace root
	Owner         string    `json:"owner"`
	LatestVersion int       `json:"latestVersion"`
	CreatedAt     time.Time `json:"createdAt"`

	Schedule  string     `json:"schedule,omitempty"` // 5-field cron expression; "" = only run by hand
	Timezone  string     `json:"timezone,omitempty"` // IANA zone the schedule is read in
	NextRunAt *time.Time `json:"nextRunAt,omitempty"`
}

type Instance struct {
	ID        string     `json:"id"`
	JobID     string     `json:"jobId"`
	JobName   string     `json:"jobName"`
	Engine    string     `json:"engine"` // spark | flink | python
	Mode      string     `json:"mode"`   // batch | streaming
	State     State      `json:"state"`
	Version   int        `json:"version"`
	Queue     string     `json:"queue"`
	Trigger   string     `json:"trigger"` // manual | cron | airflow
	Attempt   int        `json:"attempt"`
	CPU       int        `json:"cpu"`
	MemGiB    int        `json:"memGiB"`
	Progress  *int       `json:"progress,omitempty"`
	Message   string     `json:"message,omitempty"`
	Savepoint string     `json:"savepoint,omitempty"`
	K8sRef    string     `json:"k8sRef,omitempty"` // name of the SparkApplication / FlinkDeployment / Job
	StartedAt time.Time  `json:"startedAt"`
	EndedAt   *time.Time `json:"endedAt,omitempty"`

	managed bool   // backed by a real workload (reconciled against the cluster)
	pending string // action for the reconciler: stop | restart | resume | savepoint
}

type Event struct {
	Time    time.Time `json:"time"`
	Message string    `json:"message"`
}

type Queue struct {
	Name        string `json:"name"`
	CPUQuota    int    `json:"cpuQuota"`
	CPUUsed     int    `json:"cpuUsed"`
	MemQuotaGiB int    `json:"memQuotaGiB"`
	MemUsedGiB  int    `json:"memUsedGiB"`
	Pending     int    `json:"pending"`
}

type Table struct {
	Schema    string    `json:"schema"`
	Name      string    `json:"name"`
	Format    string    `json:"format"`
	Rows      int64     `json:"rows"`
	SizeBytes int64     `json:"sizeBytes"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type QueryResult struct {
	Engine    string     `json:"engine"` // "stub" until Trino is wired
	Columns   []string   `json:"columns"`
	Rows      [][]string `json:"rows"`
	ElapsedMs int        `json:"elapsedMs"`
}
