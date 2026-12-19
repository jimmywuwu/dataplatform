package api

import (
	"strings"
	"time"
)

func ip(v int) *int { return &v }

// Seed fills the store with sample data for local development.
func (s *Store) Seed() {
	now := s.now()
	for _, f := range []Folder{{ID: "folder-0001", Name: "etl"}, {ID: "folder-0002", Name: "streaming"}, {ID: "folder-0003", Name: "ops"}} {
		f := f
		f.CreatedAt = now.Add(-30 * 24 * time.Hour)
		s.folders[f.ID] = &f
	}
	s.nextFolder = 3
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	for _, j := range []Job{
		{ID: "job-0001", FolderID: "folder-0002", Name: "events-to-iceberg", Type: "flink-streaming", Description: "Kafka events into Iceberg table events_raw", Owner: "jimmy", LatestVersion: 12},
		{ID: "job-0002", FolderID: "folder-0001", Name: "daily-orders-agg", Type: "spark-batch", Description: "Daily order aggregation into orders_daily", Owner: "jimmy", LatestVersion: 7},
		{ID: "job-0003", FolderID: "folder-0001", Name: "user-dim-rebuild", Type: "spark-batch", Description: "Rebuild user dimension table", Owner: "jimmy", LatestVersion: 3},
		{ID: "job-0004", FolderID: "folder-0002", Name: "clickstream-sessionize", Type: "flink-streaming", Description: "Sessionize clickstream", Owner: "jimmy", LatestVersion: 5},
		{ID: "job-0005", FolderID: "folder-0003", Name: "inventory-sync", Type: "spark-batch", Description: "Inventory sync", Owner: "jimmy", LatestVersion: 4},
		{ID: "job-0006", FolderID: "folder-0002", Name: "fraud-signal", Type: "flink-streaming", Description: "Fraud signal detection", Owner: "jimmy", LatestVersion: 8},
	} {
		j := j
		j.CreatedAt = ago(30 * 24 * time.Hour)
		s.jobs[j.ID] = &j
		cfg := JobConfig{EngineVersion: "3.5.5", ArtifactURI: "s3://spark-artifacts/jars/" + j.Name + ".jar", MainClass: "com.example." + strings.ReplaceAll(j.Name, "-", ".") + ".Main",
			Args: []string{"--date", "${run_date}"}, Conf: map[string]string{"spark.sql.shuffle.partitions": "64"},
			Spark: &SparkSpec{DriverCores: 1, DriverMemory: "1g", ExecutorInstances: 2, ExecutorCores: 2, ExecutorMemory: "2g"}}
		if jobEngine(j.Type) == "flink" {
			cfg = JobConfig{EngineVersion: "1.20", ArtifactURI: "s3://spark-artifacts/jars/" + j.Name + ".jar", MainClass: "com.example." + strings.ReplaceAll(j.Name, "-", ".") + ".Main",
				Args: []string{}, Conf: map[string]string{"execution.checkpointing.interval": "60s"},
				Flink: &FlinkSpec{Parallelism: 2, TaskSlots: 2, JobManagerMemory: "1g", TaskManagerMemory: "2g", UpgradeMode: "savepoint"}}
		}
		s.versions[j.ID] = []JobVersion{{Version: j.LatestVersion, Config: cfg, Comment: "sample configuration", CreatedAt: j.CreatedAt}}
	}
	end := func(d time.Duration) *time.Time { t := ago(d); return &t }
	for _, i := range []Instance{
		{ID: "inst-0141", JobID: "job-0001", JobName: "events-to-iceberg", Engine: "flink", Mode: "streaming", State: StateRunning, Version: 12, Queue: "stream", Trigger: "manual", Attempt: 1, CPU: 4, MemGiB: 8, StartedAt: ago(72 * time.Hour), Savepoint: "sp-20261218-221000"},
		{ID: "inst-0152", JobID: "job-0002", JobName: "daily-orders-agg", Engine: "spark", Mode: "batch", State: StateRunning, Version: 7, Queue: "batch", Trigger: "airflow", Attempt: 1, CPU: 9, MemGiB: 18, Progress: ip(64), StartedAt: ago(12 * time.Minute)},
		{ID: "inst-0153", JobID: "job-0003", JobName: "user-dim-rebuild", Engine: "spark", Mode: "batch", State: StateQueued, Version: 3, Queue: "batch", Trigger: "airflow", Attempt: 1, StartedAt: ago(4 * time.Minute), Message: "waiting for 9 cores / 18 GiB; queue not admitted yet"},
		{ID: "inst-0150", JobID: "job-0004", JobName: "clickstream-sessionize", Engine: "flink", Mode: "streaming", State: StateUpgrading, Version: 5, Queue: "stream", Trigger: "manual", Attempt: 1, CPU: 2, MemGiB: 4, StartedAt: ago(5 * time.Minute), Savepoint: "sp-20261219-134200"},
		{ID: "inst-0149", JobID: "job-0002", JobName: "daily-orders-agg", Engine: "spark", Mode: "batch", State: StateSucceeded, Version: 7, Queue: "batch", Trigger: "cron", Attempt: 1, StartedAt: ago(7 * time.Hour), EndedAt: end(7*time.Hour - 7*time.Minute)},
		{ID: "inst-0148", JobID: "job-0005", JobName: "inventory-sync", Engine: "spark", Mode: "batch", State: StateFailed, Version: 4, Queue: "batch", Trigger: "airflow", Attempt: 2, StartedAt: ago(10 * time.Hour), EndedAt: end(10*time.Hour - 2*time.Minute), Message: "Executor 2 OOMKilled (limit 2Gi); not retryable"},
		{ID: "inst-0147", JobID: "job-0006", JobName: "fraud-signal", Engine: "flink", Mode: "streaming", State: StateSuspended, Version: 8, Queue: "stream", Trigger: "manual", Attempt: 1, StartedAt: ago(30 * time.Hour), EndedAt: end(19 * time.Hour), Savepoint: "sp-20261218-182000"},
	} {
		i := i
		s.instances[i.ID] = &i
		s.events[i.ID] = []Event{{Time: i.StartedAt, Message: "submitted by " + i.Trigger + ", version v" + itoa(i.Version)}}
		if i.State != StateQueued {
			s.events[i.ID] = append(s.events[i.ID], Event{Time: i.StartedAt.Add(40 * time.Second), Message: "queue admitted, workload created"})
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}
