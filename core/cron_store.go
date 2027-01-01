package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// CronStore publishes immutable snapshots. The scheduler and the digest belong
// to the writer sequence; readers only need mu to access the published jobs.
type CronStore struct {
	path           string
	mu             sync.Mutex
	jobs           []*CronJob
	tail           chan struct{}
	digest         [sha256.Size]byte
	scheduler      *CronScheduler
	nextGeneration uint64
}

func NewCronStore(dataDir string) (*CronStore, error) {
	dir := filepath.Join(dataDir, "crons")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &CronStore{path: filepath.Join(dir, "jobs.json")}
	if err := s.refresh(); err != nil {
		// Start the watcher even when the first read fails. Every write
		// still requires a successful refresh, so the file stays intact.
		slog.Warn("cron: waiting for a readable jobs file", "error", err)
	}
	return s, nil
}

// Sequence writers (including reloads) in arrival order. No mutex spans a
// wait, disk operation or call into robfig. No permanent store worker to stop.
func (s *CronStore) beginWrite() func() {
	done := make(chan struct{})
	s.mu.Lock()
	prev := s.tail
	s.tail = done
	s.mu.Unlock()
	if prev != nil {
		<-prev
	}
	return func() { close(done) }
}

func (s *CronStore) read() ([]byte, [sha256.Size]byte, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, [sha256.Size]byte{}, nil
	}
	return data, sha256.Sum256(data), err
}

// refresh is also the read side of every mutation. MarkRun can discover an
// external edit before the ticker does, so it must reconcile that edit too.
func (s *CronStore) refresh() error {
	data, digest, err := s.read()
	if err != nil || digest == s.digest {
		return err
	}
	jobs := []*CronJob{}
	if data != nil {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields() // never erase unrecognized external fields on the next save
		if err := dec.Decode(&jobs); err != nil {
			return fmt.Errorf("read %s: %w", s.path, err)
		}
		if jobs == nil || len(bytes.TrimSpace(data[dec.InputOffset():])) != 0 {
			return fmt.Errorf("expected one cron job array in %s", s.path)
		}
	}
	old := make(map[string]*CronJob, len(s.jobs))
	for _, job := range s.jobs {
		old[job.ID] = job
	}
	var bindings scheduledSessions
	seen := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		if job == nil || strings.TrimSpace(job.ID) == "" || seen[job.ID] {
			return fmt.Errorf("missing or duplicate cron job id in %s", s.path)
		}
		// Go can parse a timestamp with a +24:00 offset but cannot
		// encode it back to JSON. Never publish an unwritable snapshot.
		for _, stamp := range [...]time.Time{job.CreatedAt, job.LastStartedAt, job.LastRun} {
			if _, err := stamp.MarshalJSON(); err != nil {
				return fmt.Errorf("invalid cron timestamp for %q: %w", job.ID, err)
			}
		}
		seen[job.ID] = true
		prev := old[job.ID]
		if prev != nil && job.CreatedAt.Equal(prev.CreatedAt) {
			job.generation = prev.generation
		} else {
			prev = nil
			s.nextGeneration++
			job.generation = s.nextGeneration
		}
		if s.scheduler != nil {
			if prev == nil || prev.SessionKey != job.SessionKey || prev.Project != job.Project {
				if bindings == nil {
					s.scheduler.mu.RLock()
					engines := maps.Clone(s.scheduler.engines)
					s.scheduler.mu.RUnlock()
					bindings, err = collectScheduledSessions(engines)
					if err != nil {
						return err
					}
				}
				if len(bindings) > 0 {
					if err := bindings.checkCronBinding(job); err != nil {
						return err
					}
				}
			}
			if err := s.scheduler.validateExternal(prev, job); err != nil {
				// The caller did not supply this invalid field. Do not classify
				// a broken snapshot as a bad command on an unrelated job.
				return fmt.Errorf("external cron job %q: %v", job.ID, err)
			}
		}
	}
	s.publish(jobs, digest)
	return nil
}

func (cs *CronScheduler) validateExternal(prev, job *CronJob) error {
	if prev == nil || prev.CronExpr != job.CronExpr || prev.SessionMode != job.SessionMode || (!prev.Enabled && job.Enabled) {
		return cs.validateAdmission(job, false)
	}
	return validateCronChange(prev, job)
}

func (cs *CronScheduler) validateAdmission(job *CronJob, override bool) error {
	if err := validateCronJob(job); err != nil {
		return err
	}
	return cs.Policy().Validate(job, override)
}

func (s *CronStore) publish(jobs []*CronJob, digest [sha256.Size]byte) {
	s.mu.Lock()
	s.jobs = jobs
	s.digest = digest
	s.mu.Unlock()
	if s.scheduler != nil {
		s.scheduler.reconcile(jobs)
	}
}

var errCronChanged = errors.New("jobs.json changed during cron write")

// transact applies a repeatable edit to the latest on-disk snapshot. Do not
// silently overwrite a writer that committed during staging/fsync. External
// processes needing strict serialization should use IPC; rename is not CAS.
func (s *CronStore) transact(edit func(*[]*CronJob) error) error {
	defer s.beginWrite()()
	for range 3 {
		if err := s.refresh(); err != nil {
			return err
		}
		jobs := slices.Clone(s.jobs)
		if err := edit(&jobs); err != nil {
			return err
		}
		data, err := json.MarshalIndent(jobs, "", "  ")
		if err != nil {
			return err
		}
		err = atomicWriteFileChecked(s.path, data, 0o644, func() error {
			_, current, err := s.read()
			if err != nil {
				return err
			}
			if current != s.digest {
				return errCronChanged
			}
			return nil
		})
		if errors.Is(err, errCronChanged) {
			continue
		}
		if err != nil {
			return fmt.Errorf("persist cron change: %w", err)
		}
		s.publish(jobs, sha256.Sum256(data))
		return nil
	}
	return errCronChanged
}

func (s *CronStore) Add(job *CronJob) error {
	return s.add(job, false)
}

func (s *CronStore) add(job *CronJob, override bool) error {
	if job == nil || strings.TrimSpace(job.ID) == "" {
		return errors.New("cron job id is required")
	}
	return s.transact(func(jobs *[]*CronJob) error {
		for _, existing := range *jobs {
			if existing.ID == job.ID {
				return fmt.Errorf("duplicate cron job id %q", job.ID)
			}
		}
		// Store().Add also registers live jobs. It must not bypass the gate.
		if s.scheduler != nil {
			if err := s.scheduler.validateAdmission(job, override); err != nil {
				return err
			}
			job.SessionMode = cronJobSessionMode(job.SessionMode)
		}
		next := job.clone()
		s.nextGeneration++
		next.generation = s.nextGeneration
		*jobs = append(*jobs, next)
		return nil
	})
}

func (s *CronStore) Remove(id string) bool {
	return cronSaved(id, s.remove(id))
}

func (s *CronStore) remove(id string) error {
	return s.transact(func(jobs *[]*CronJob) error {
		for i, job := range *jobs {
			if job.ID == id {
				*jobs = slices.Delete(*jobs, i, i+1)
				return nil
			}
		}
		return ErrCronJobNotFound
	})
}

func cronSaved(id string, err error) bool {
	if err != nil && !errors.Is(err, ErrCronJobNotFound) {
		slog.Warn("cron: change rejected", "id", id, "error", err)
	}
	return err == nil
}

func (s *CronStore) change(id string, edit func(*CronJob) error) error {
	return s.transact(func(jobs *[]*CronJob) error {
		for i, job := range *jobs {
			if job.ID == id {
				next := job.clone()
				if err := edit(next); err != nil {
					return err
				}
				(*jobs)[i] = next
				return nil
			}
		}
		return fmt.Errorf("%w: %q", ErrCronJobNotFound, id)
	})
}

func (s *CronStore) SetEnabled(id string, enabled bool) bool {
	return s.Update(id, "enabled", enabled)
}

func (s *CronStore) SetMute(id string, mute bool) bool {
	return s.Update(id, "mute", mute)
}

func (s *CronStore) ToggleMute(id string) (newState bool, ok bool) {
	err := s.change(id, func(j *CronJob) error {
		j.Mute = !j.Mute
		newState = j.Mute
		return nil
	})
	return newState, cronSaved(id, err)
}

// MarkStarted checks the exact snapshot being started, including on a
// conflict retry. Callers receive a private copy, never the published job.
func (s *CronStore) MarkStarted(id string, startedAt time.Time, checks ...func(*CronJob) error) error {
	return s.change(id, func(job *CronJob) error {
		job.LastStartedAt = startedAt
		for _, check := range checks {
			if err := check(job.clone()); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *CronStore) MarkRun(id string, err error) {
	s.markRun(id, err, nil)
}

func (s *CronStore) markRun(id string, err error, source *CronJob) {
	cronSaved(id, s.change(id, func(job *CronJob) error {
		if source != nil && source.generation != job.generation {
			return errCronSuperseded
		}
		job.LastRun = time.Now()
		job.LastError = ""
		if err != nil {
			job.LastError = err.Error()
		}
		return nil
	}))
}

func (s *CronStore) Update(id string, field string, value any) bool {
	return cronSaved(id, s.updateFields(id, map[string]any{field: value}))
}

func (s *CronStore) updateFields(id string, fields map[string]any, checks ...func(*CronJob) error) error {
	return s.editFields(id, fields, false, checks...)
}

func (s *CronStore) editFields(id string, fields map[string]any, override bool, checks ...func(*CronJob) error) error {
	return s.change(id, func(next *CronJob) error {
		prev := *next
		gate := false
		for field, value := range fields {
			if err := updateJobField(next, field, value); err != nil {
				return err
			}
			gate = gate || CronEditNeedsPolicy(field, value)
		}
		for _, check := range checks {
			if err := check(next); err != nil {
				return err
			}
		}
		if gate && s.scheduler != nil {
			return s.scheduler.validateAdmission(next, override)
		}
		if err := validateCronChange(&prev, next); err != nil {
			return err
		}
		if override {
			slog.Warn("cron: policy override not needed", "phase", "validation", "id", id, "project", next.Project)
		}
		return nil
	})
}

func (s *CronStore) List() []*CronJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*CronJob, len(s.jobs))
	for i, j := range s.jobs {
		out[i] = j.clone()
	}
	return out
}

func (s *CronStore) ListByProject(project string) []*CronJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*CronJob
	for _, j := range s.jobs {
		if j.Project == project {
			out = append(out, j.clone())
		}
	}
	return out
}

func (s *CronStore) ListBySessionKey(sessionKey string) []*CronJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*CronJob
	for _, j := range s.jobs {
		if j.SessionKey == sessionKey {
			out = append(out, j.clone())
		}
	}
	return out
}

func (s *CronStore) Get(id string) *CronJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.ID == id {
			return j.clone()
		}
	}
	return nil
}
