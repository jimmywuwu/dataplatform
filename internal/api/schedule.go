package api

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// parseSchedule reads a standard 5-field cron expression evaluated in the given IANA time zone.
func parseSchedule(expr, tz string) (cron.Schedule, error) {
	if len(strings.Fields(expr)) != 5 {
		return nil, invalid("schedule must have 5 fields: minute hour day month weekday")
	}
	if _, err := time.LoadLocation(tz); err != nil || tz == "Local" {
		return nil, invalid("unknown time zone " + tz)
	}
	sc, err := cron.ParseStandard("CRON_TZ=" + tz + " " + expr)
	if err != nil {
		return nil, invalid("invalid schedule: " + err.Error())
	}
	return sc, nil
}

// setSchedule validates and stores a job's schedule ("" switches it off). The caller holds the lock.
func (s *Store) setSchedule(j *Job, expr, tz string) error {
	expr = strings.Join(strings.Fields(expr), " ")
	if expr == "" {
		j.Schedule, j.Timezone, j.NextRunAt = "", "", nil
		return nil
	}
	if tz == "" {
		tz = "UTC"
	}
	sc, err := parseSchedule(expr, tz)
	if err != nil {
		return err
	}
	next := sc.Next(s.now())
	if next.IsZero() {
		return invalid("schedule never runs")
	}
	j.Schedule, j.Timezone, j.NextRunAt = expr, tz, &next
	return nil
}

// RunDue submits every job whose next run time has passed. Runs missed while the API was down are made up for once.
// A job that is still active is skipped, so runs of one job never overlap.
func (s *Store) RunDue() {
	s.mu.Lock()
	now := s.now()
	var due []string
	for id, j := range s.jobs {
		if j.Schedule == "" || j.NextRunAt == nil || now.Before(*j.NextRunAt) {
			continue
		}
		if err := s.setSchedule(j, j.Schedule, j.Timezone); err != nil {
			log.Printf("schedule of %s: %v", j.Name, err)
			continue
		}
		if s.hasActive(id) {
			log.Printf("schedule of %s: skipped, the previous run is still active", j.Name)
			continue
		}
		due = append(due, id)
	}
	s.mu.Unlock()
	for _, id := range due {
		if _, err := s.Submit(id, "cron"); err != nil {
			log.Printf("schedule of %s: %v", id, err)
		}
	}
}

// RunScheduler loops until ctx is cancelled.
func (s *Store) RunScheduler(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.RunDue()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
