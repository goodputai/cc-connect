package core

import (
	"errors"
	"log/slog"
	"time"

	"github.com/robfig/cron/v3"
)

type cronRegistration struct {
	id         cron.EntryID
	expr       string
	generation uint64
}

var errCronSuperseded = errors.New("cron registration superseded")

// The scheduler lifecycle and registration changes share the store's writer
// sequence. Never wait for the watcher while occupying a writer slot.
func (cs *CronScheduler) Start() error {
	defer cs.store.beginWrite()()
	if cs.watchCancel != nil {
		return nil
	}
	if err := cs.store.refresh(); err != nil {
		slog.Warn("cron: starting from last good snapshot", "error", err)
	}
	cs.reconcile(cs.store.jobs)
	cs.watchCancel, cs.watchDone = make(chan struct{}), make(chan struct{})
	cs.cron.Start()
	go cs.watch(cs.watchCancel, cs.watchDone)
	slog.Info("cron: scheduler started", "jobs", len(cs.store.jobs))
	return nil
}

func (cs *CronScheduler) watch(cancel, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(cs.reloadInterval)
	defer ticker.Stop()
	for {
		select {
		case <-cancel:
			return
		case <-ticker.C:
			if err := cs.Reload(); err != nil {
				slog.Warn("cron: retaining last good snapshot", "error", err)
			}
		}
	}
}

func (cs *CronScheduler) Stop() {
	finish := cs.store.beginWrite()
	done := cs.watchDone
	if cs.watchCancel != nil {
		close(cs.watchCancel)
		cs.watchCancel = nil
		cs.cron.Stop()
		// Retire the registration tokens and the clock together. Old callbacks
		// cannot claim a new start, even if Stop is followed by Start at once.
		cs.mu.Lock()
		cs.cron = cron.New()
		clear(cs.entries)
		cs.mu.Unlock()
	}
	finish()
	if done != nil {
		<-done
	}
}

// Reload also runs on the polling interval and before every disk mutation.
func (cs *CronScheduler) Reload() error {
	defer cs.store.beginWrite()()
	return cs.store.refresh()
}

// A description change, MarkStarted or MarkRun must not reset @every.
// The writer sequence serializes registration changes. cs.mu only protects
// publication to concurrent NextRun callers, never a blocking robfig call.
func (cs *CronScheduler) reconcile(jobs []*CronJob) {
	wanted := make(map[string]*CronJob, len(jobs))
	for _, job := range jobs {
		if job.Enabled {
			wanted[job.ID] = job
		}
	}
	for id, entry := range cs.entries {
		if job := wanted[id]; job != nil && job.CronExpr == entry.expr && job.generation == entry.generation {
			delete(wanted, id)
			continue
		}
		cs.cron.Remove(entry.id)
		cs.mu.Lock()
		delete(cs.entries, id)
		cs.mu.Unlock()
	}
	for id, job := range wanted {
		expr := job.CronExpr
		schedule, err := parseCronScheduleIn(expr, nil)
		if err != nil {
			slog.Warn("cron: cannot register persisted job", "id", id, "error", err)
			continue
		}
		entry := &cronRegistration{expr: expr, generation: job.generation}
		entry.id = cs.cron.Schedule(schedule, cron.FuncJob(func() {
			err := cs.runJob(id, entry, true)
			if err != nil && !errors.Is(err, errCronSuperseded) && !errors.Is(err, ErrCronJobNotFound) {
				slog.Error("cron: cannot start job", "id", id, "error", err)
			}
		}))
		cs.mu.Lock()
		cs.entries[id] = entry
		cs.mu.Unlock()
	}
}
