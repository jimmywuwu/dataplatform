package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"time"
)

// The store lives in memory and is mirrored to one JSON file. That is enough for a single API replica,
// which is all the reconciler and the scheduler support anyway.

type savedInstance struct {
	Instance
	Managed bool   `json:"managed"`
	Pending string `json:"pending,omitempty"`
}

type snapshot struct {
	Jobs        map[string]*Job          `json:"jobs"`
	Folders     map[string]*Folder       `json:"folders"`
	Versions    map[string][]JobVersion  `json:"versions"`
	NeedsConfig map[string]bool          `json:"needsConfig"`
	Instances   map[string]savedInstance `json:"instances"`
	Events      map[string][]Event       `json:"events"`
	NextFolder  int                      `json:"nextFolder"`
	NextJob     int                      `json:"nextJob"`
	NextInst    int                      `json:"nextInst"`
}

func (s *Store) marshal() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sn := snapshot{Jobs: s.jobs, Folders: s.folders, Versions: s.versions, NeedsConfig: s.needsConfig, Events: s.events,
		Instances: map[string]savedInstance{}, NextFolder: s.nextFolder, NextJob: s.nextJob, NextInst: s.nextInst}
	for id, i := range s.instances {
		sn.Instances[id] = savedInstance{*i, i.managed, i.pending}
	}
	return json.Marshal(sn)
}

// Load restores the store from path and reports whether the file existed. An unreadable file is an error, so that it
// is never silently replaced by an empty store.
func (s *Store) Load(path string) (bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	n := NewStore()
	sn := snapshot{Jobs: n.jobs, Folders: n.folders, Versions: n.versions, NeedsConfig: n.needsConfig, Events: n.events}
	if err := json.Unmarshal(b, &sn); err != nil {
		return false, fmt.Errorf("%s: %w", path, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs, s.folders, s.versions, s.needsConfig, s.events = sn.Jobs, sn.Folders, sn.Versions, sn.NeedsConfig, sn.Events
	s.nextFolder, s.nextJob, s.nextInst = sn.NextFolder, sn.NextJob, sn.NextInst
	s.instances = map[string]*Instance{}
	for id, x := range sn.Instances {
		i := x.Instance
		i.managed, i.pending = x.Managed, x.Pending
		s.instances[id] = &i
	}
	return true, nil
}

func writeFileAtomic(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // no-op after the rename
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// RunPersister writes the store to path whenever it changed, and once more when ctx ends.
func (s *Store) RunPersister(ctx context.Context, path string, every time.Duration) {
	var last []byte
	save := func() {
		b, err := s.marshal()
		if err == nil && !bytes.Equal(b, last) {
			if err = writeFileAtomic(path, b); err == nil {
				last = b
			}
		}
		if err != nil {
			log.Printf("saving state: %v", err)
		}
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		save()
		select {
		case <-ctx.Done():
			save()
			return
		case <-t.C:
		}
	}
}
