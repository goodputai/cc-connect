package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type cronProbeAgent struct {
	stubAgent
	starts  chan string
	release chan struct{}
}

type cronProbeSession struct {
	*resultAgentSession
	probe *cronProbeAgent
}

func (a *cronProbeAgent) StartSession(context.Context, string) (AgentSession, error) {
	return &cronProbeSession{newResultAgentSession("done"), a}, nil
}

func (s *cronProbeSession) Send(prompt, session string, images []ImageAttachment, files []FileAttachment) error {
	s.probe.starts <- prompt
	<-s.probe.release
	return s.resultAgentSession.Send(prompt, session, images, files)
}

type cronProbePlatform struct{ stubPlatformEngine }

func (*cronProbePlatform) ReconstructReplyCtx(key string) (any, error) { return key, nil }

func newCronProbe(t *testing.T, ids ...string) (*CronScheduler, *cronProbeAgent) {
	t.Helper()
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	cs.reloadInterval = 25 * time.Millisecond
	p := DefaultCronPolicy()
	p.AllowlistIDs = ids // real sub-minute ticks only for these test IDs
	cs.SetPolicy(p)
	a := &cronProbeAgent{starts: make(chan string, 16), release: make(chan struct{})}
	e := NewEngine("probe", a, []Platform{&cronProbePlatform{stubPlatformEngine{n: "test"}}}, "", LangEnglish)
	e.SetCronScheduler(cs)
	cs.RegisterEngine("probe", e)
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-a.release:
		default:
			close(a.release)
		}
		cs.Stop()
		e.cancel()
	})
	return cs, a
}

func probeJob(id, expr string) *CronJob {
	return &CronJob{ID: id, Project: "probe", SessionKey: "test:" + id, CronExpr: expr, Prompt: id, Enabled: true, SessionMode: "new_per_run", CreatedAt: time.Now()}
}

func writeCronSnapshot(t *testing.T, s *CronStore, jobs ...*CronJob) {
	t.Helper()
	data, err := json.Marshal(jobs)
	if err != nil {
		t.Fatal(err)
	}
	if err = AtomicWriteFile(s.path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readCronSnapshot(t *testing.T, s *CronStore) map[string]*CronJob {
	t.Helper()
	data, err := os.ReadFile(s.path)
	if err != nil {
		t.Fatal(err)
	}
	var jobs []*CronJob
	if err = json.Unmarshal(data, &jobs); err != nil {
		t.Fatal(err)
	}
	out := make(map[string]*CronJob)
	for _, j := range jobs {
		out[j.ID] = j
	}
	return out
}

func awaitCron(t *testing.T, label string, ready func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ready() {
			return
		}
	}
	t.Fatalf("timeout waiting for %s", label)
}

func TestCronLiveAddPersistsStartBeforeCompletion(t *testing.T) {
	cs, agent := newCronProbe(t, "live")
	job := probeJob("live", "@every 1s")
	before := time.Now()
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	next := cs.NextRun(job.ID)
	if next.IsZero() {
		t.Fatal("online add not registered")
	}
	select {
	case prompt := <-agent.starts:
		if !strings.Contains(prompt, job.Prompt) {
			t.Fatalf("unexpected prompt %q", prompt)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("live cron missed scheduled tick")
	}
	disk := readCronSnapshot(t, cs.store)[job.ID]
	if disk.LastStartedAt.Before(before) || disk.LastStartedAt.Before(next) || !disk.LastRun.IsZero() || !cs.store.Get(job.ID).LastStartedAt.Equal(disk.LastStartedAt) {
		t.Fatalf("during blocked agent.Send: %+v next=%v", disk, next)
	}
	t.Logf("agent blocked, next=%v last_started_at=%v last_run=%v", next, disk.LastStartedAt, disk.LastRun)
	if err := cs.DisableJob(job.ID); err != nil {
		t.Fatal(err)
	}
	close(agent.release)
	awaitCron(t, "completion", func() bool { return !cs.store.Get(job.ID).LastRun.IsZero() })
	done := readCronSnapshot(t, cs.store)[job.ID]
	if done.LastRun.Before(disk.LastStartedAt) || !done.LastStartedAt.Equal(disk.LastStartedAt) || done.LastError != "" {
		t.Fatalf("completion=%+v", done)
	}
	t.Logf("released, last_run=%v", done.LastRun)
}

func TestCronReloadExternalSchedulesAndStops(t *testing.T) {
	cs, agent := newCronProbe(t, "edited", "added")
	close(agent.release)
	for _, id := range []string{"edited", "unchanged"} {
		if err := cs.AddJob(probeJob(id, "@every 2h")); err != nil {
			t.Fatal(err)
		}
	}
	original := cs.NextRun("unchanged")
	edited := cs.store.Get("edited")
	edited.CronExpr = "@every 1s"
	same := cs.store.Get("unchanged")
	same.Description = "external metadata"
	writeCronSnapshot(t, cs.store, same, edited, probeJob("added", "@every 1s"))
	// No call to Reload or to a mutator. The first activation must come
	// from the watcher registering the new and changed schedules.
	awaitCron(t, "two automatic activations", func() bool {
		for _, id := range []string{"edited", "added"} {
			j := cs.store.Get(id)
			if j == nil || j.LastRun.IsZero() || j.LastError != "" {
				return false
			}
		}
		return true
	})
	if len(agent.starts) != 2 || !cs.NextRun("unchanged").Equal(original) || cs.store.Get("unchanged").Description != same.Description {
		t.Fatalf("starts=%d, expected exactly two and no reset of unrelated schedule", len(agent.starts))
	}
	t.Logf("external edit and add fired, calls=%d", len(agent.starts))
	edited = cs.store.Get("edited")
	edited.Enabled = false
	writeCronSnapshot(t, cs.store, same, edited)
	awaitCron(t, "automatic disable and removal", func() bool {
		return cs.store.Get("added") == nil && cs.NextRun("edited").IsZero() && cs.NextRun("added").IsZero()
	})
	time.Sleep(1200 * time.Millisecond)
	if len(agent.starts) != 2 || !cs.NextRun("unchanged").Equal(original) {
		t.Fatal("stale callback fired after disable/delete")
	}
	t.Log("disabled and removed jobs stayed stopped past the next tick")
	done := cs.watchDone
	cs.Stop()
	select {
	case <-done:
	default:
		t.Fatal("watcher still running")
	}
}

func TestCronMarkRunReconcilesBeforePolling(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	cs.reloadInterval = time.Hour
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	defer cs.Stop()
	job := probeJob("existing", "@every 2h")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	external := probeJob("external", "@every 3h")
	job.Prompt = "external edit"
	writeCronSnapshot(t, store, job, external)
	store.MarkRun(job.ID, errors.New("probe"))
	saved := readCronSnapshot(t, store)
	if len(saved) != 2 || saved[job.ID].Prompt != job.Prompt || saved[job.ID].LastError != "probe" || cs.NextRun(external.ID).IsZero() {
		t.Fatalf("lost external edit or schedule: %+v", saved)
	}
	writeCronSnapshot(t, store, external)
	store.MarkRun(job.ID, nil)
	if store.Get(job.ID) != nil || !cs.NextRun(job.ID).IsZero() || len(readCronSnapshot(t, store)) != 1 {
		t.Fatal("MarkRun resurrected externally removed job")
	}
}

func TestCronStoreRetriesConflictingWrite(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	job := probeJob("conflict", "@daily")
	if err := store.Add(job); err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = store.updateFields(job.ID, map[string]any{"mute": true}, func(*CronJob) error {
		calls++
		if calls == 1 {
			job.Prompt = "committed while editing"
			writeCronSnapshot(t, store, job)
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	saved := readCronSnapshot(t, store)[job.ID]
	if !saved.Mute || saved.Prompt != job.Prompt {
		t.Fatalf("lost edit: %+v", saved)
	}
	err = store.updateFields(job.ID, map[string]any{"description": "local"}, func(*CronJob) error {
		calls++
		job.Description = fmt.Sprintf("external %d", calls)
		writeCronSnapshot(t, store, job)
		return nil
	})
	if !errors.Is(err, errCronChanged) || calls != 5 || readCronSnapshot(t, store)[job.ID].Description != job.Description {
		t.Fatalf("unbounded retry or overwrite: %d %v", calls, err)
	}
}

func TestCronReloadRejectsBadSnapshotWithoutOverwrite(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	job := probeJob("stable", "@daily")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	valid, err := os.ReadFile(store.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"[", "null", "[null]", "[] []", `[{"id":"dupe","session_key":"test:x","session_mode":"new_per_run","cron_expr":"@daily"},{"id":"dupe"}]`, `[{"id":"unknown","other":3}]`, strings.Replace(string(valid), "@daily", "@hourly", 1), strings.Replace(string(valid), "new_per_run", "reuse", 1)} {
		if err := os.WriteFile(store.path, []byte(bad), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := cs.Reload(); err == nil {
			t.Fatalf("accepted %q", bad)
		}
		if err := cs.UpdateJob(job.ID, "mute", true); err == nil {
			t.Fatal("wrote over rejected external edit")
		}
		store.MarkRun(job.ID, nil)
		after, err := os.ReadFile(store.path)
		if err != nil || string(after) != bad || store.Get(job.ID).Mute || !store.Get(job.ID).LastRun.IsZero() {
			t.Fatalf("last good snapshot changed or lost disk edits: %s", after)
		}
	}
	writeCronSnapshot(t, store, probeJob("recovered", "@daily"))
	if err := cs.Reload(); err != nil || store.Get("recovered") == nil || store.Get(job.ID) != nil {
		t.Fatalf("recovery failed: %v", err)
	}
}

func TestCronConcurrentReloadAndMutation(t *testing.T) {
	cs, _ := newCronProbe(t)
	job := probeJob("race", "@every 2h")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	original := cs.NextRun(job.ID)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range 12 {
				switch i {
				case 0:
					if err := cs.Reload(); err != nil {
						t.Error(err)
					}
				case 1:
					cs.store.MarkRun(job.ID, nil)
				case 2:
					if err := cs.UpdateJob(job.ID, "mute", n%2 == 0); err != nil {
						t.Error(err)
					}
				case 3:
					if !cs.NextRun(job.ID).Equal(original) || len(cs.store.List()) != 1 {
						t.Error("inconsistent snapshot")
					}
				}
			}
		}()
	}
	wg.Wait()
	if !cs.NextRun(job.ID).Equal(original) || len(cs.cron.Entries()) != 1 || cs.store.Get(job.ID).LastRun.IsZero() {
		t.Fatal("registrations drifted")
	}
}

func TestCronStorePolicyAndLegacyCleanup(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	legacy := probeJob("old", "@hourly")
	legacy.SessionMode = "reuse"
	if err := store.Add(legacy); err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	defer cs.Stop()
	if cs.NextRun("old").IsZero() {
		t.Fatal("startup did not preserve legacy schedule")
	}
	if err := store.Add(probeJob("new", "@hourly")); err == nil {
		t.Fatal("live Store.Add bypass")
	}
	for field, value := range map[string]any{"mute": true, "silent": true, "prompt": "fix me", "description": "paused", "enabled": false} {
		if err := cs.UpdateJob("old", field, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := cs.EnableJob("old"); err == nil || store.SetEnabled("old", true) {
		t.Fatal("legacy task re-enabled")
	}
	for _, field := range []string{"last_started_at", "LastStartedAt", "last_run", "ID", "CronExpr", "SessionMode", "_session_mode"} {
		if err := cs.UpdateJob("old", field, "bad"); err == nil {
			t.Fatalf("accepted field %q", field)
		}
	}
	if !cs.NextRun("old").IsZero() || store.Get("old").Enabled {
		t.Fatal("cleanup undone")
	}
	p := DefaultCronPolicy()
	p.AllowlistIDs = []string{"old"}
	cs.SetPolicy(p)
	p.AllowlistIDs[0] = "other"
	if err := cs.EnableJob("old"); err != nil {
		t.Fatal(err)
	}
	if cs.NextRun("old").IsZero() || !cs.RemoveJob("old") || !cs.NextRun("old").IsZero() {
		t.Fatal("enable/delete failed")
	}
}

func TestCronSupersededCallbacksAndRestart(t *testing.T) {
	cs, agent := newCronProbe(t)
	close(agent.release)
	job := probeJob("obsolete", "@every 2h")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	original := cs.registrationForTest(job.ID)
	job.CronExpr = "@every 3h"
	// The old callback discovers a different on-disk schedule before polling.
	writeCronSnapshot(t, cs.store, job)
	cs.runJob(job.ID, original, true)
	if cs.registrationForTest(job.ID) == original {
		t.Fatal("old registration survived external edit")
	}
	replaced := cs.registrationForTest(job.ID)
	cs.Stop()
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	cs.runJob(job.ID, replaced, true)
	if len(agent.starts) != 0 || !cs.store.Get(job.ID).LastStartedAt.IsZero() || len(cs.cron.Entries()) != 1 {
		t.Fatal("stale callback executed or scheduler registered twice")
	}
}

func (cs *CronScheduler) registrationForTest(id string) *cronRegistration {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.entries[id]
}

func TestCronManualClaimUsesCurrentDiskAndAuthorization(t *testing.T) {
	cs, agent := newCronProbe(t)
	job := probeJob("manual", "@daily")
	job.Enabled = false
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	job.Prompt = "updated on disk before the request"
	writeCronSnapshot(t, cs.store, job)
	if err := cs.RunJobNow(job.ID); err != nil {
		t.Fatal(err)
	}
	if readCronSnapshot(t, cs.store)[job.ID].LastStartedAt.IsZero() {
		t.Fatal("acknowledged before recording the start")
	}
	select {
	case prompt := <-agent.starts:
		if !strings.Contains(prompt, job.Prompt) {
			t.Fatalf("executed stale prompt %q", prompt)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no manual start")
	}
	close(agent.release)
	awaitCron(t, "manual completion", func() bool { return !cs.store.Get(job.ID).LastRun.IsZero() })
	shell := probeJob(job.ID, "@daily")
	shell.Prompt, shell.Exec = "", "echo denied"
	writeCronSnapshot(t, cs.store, shell)
	e := cs.engines[job.Project]
	p := &stubPlatformEngine{n: "test"}
	e.cmdCronExec(p, &Message{UserID: "not-an-admin", ReplyCtx: "ctx"}, []string{job.ID})
	if !sentContains(p.getSent(), e.i18n.Tf(MsgAdminRequired, "/cron exec")) || !cs.store.Get(job.ID).LastStartedAt.IsZero() {
		t.Fatalf("authorization did not use current job: %v", p.getSent())
	}
	if err := os.WriteFile(cs.store.path, []byte("["), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cs.RunJobNow(job.ID); err == nil {
		t.Fatal("acknowledged unreadable file")
	}
	writeCronSnapshot(t, cs.store, probeJob("other", "@daily"))
	if err := cs.RunJobNow(job.ID); !errors.Is(err, ErrCronJobNotFound) {
		t.Fatalf("deleted before request: %v", err)
	}
}

func TestCronReplacementRejectsOldCallbackAndCompletion(t *testing.T) {
	cs, agent := newCronProbe(t)
	job := probeJob("same", "@every 2h")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	entry := cs.registrationForTest(job.ID)
	done := make(chan error, 1)
	go func() { done <- cs.runJob(job.ID, entry, true) }()
	select {
	case <-agent.starts:
	case <-time.After(3 * time.Second):
		t.Fatal("no start")
	}
	replacement := probeJob(job.ID, job.CronExpr)
	replacement.CreatedAt = job.CreatedAt.Add(time.Minute)
	writeCronSnapshot(t, cs.store, replacement)
	if err := cs.Reload(); err != nil {
		t.Fatal(err)
	}
	if err := cs.runJob(job.ID, entry, true); !errors.Is(err, errCronSuperseded) {
		t.Fatalf("old callback accepted: %v", err)
	}
	// Even restoring the exact original JSON after an observed deletion
	// cannot reattach the in-flight run to a new job.
	if !cs.RemoveJob(job.ID) {
		t.Fatal("delete failed")
	}
	writeCronSnapshot(t, cs.store, job)
	if err := cs.Reload(); err != nil {
		t.Fatal(err)
	}
	close(agent.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("old run stuck")
	}
	got := readCronSnapshot(t, cs.store)[job.ID]
	if !got.LastStartedAt.IsZero() || !got.LastRun.IsZero() || got.LastError != "" || !got.CreatedAt.Equal(job.CreatedAt) {
		t.Fatalf("old run wrote new task: %+v", got)
	}
}

func TestCronReloadValidatesExternalCandidate(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	cs.RegisterEngine("self", scheduledEngineFixture(t, "self", scheduledSelfKey))
	job := probeJob("binding", "@daily")
	job.Project, job.SessionKey = "self", scheduledSelfKey
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"mode", "timeout", "empty", "foreign", "project", "commands", "replacement"} {
		bad := job.clone()
		switch field {
		case "mode":
			bad.Mode = "invalid"
		case "timeout":
			n := -1
			bad.TimeoutMins = &n
		case "empty":
			bad.SessionKey = ""
		case "foreign":
			bad.SessionKey = scheduledOtherKey
		case "project":
			bad.Project = "unknown"
		case "commands":
			bad.Exec = "echo ambiguous"
		case "replacement":
			bad.CreatedAt = bad.CreatedAt.Add(time.Minute)
			bad.SessionMode = "reuse"
		}
		writeCronSnapshot(t, store, bad)
		if err := cs.Reload(); err == nil {
			t.Errorf("accepted invalid %s", field)
		}
	}
	if got := store.Get(job.ID); got.SessionKey != scheduledSelfKey || got.Mode != "" || got.TimeoutMins != nil || got.Exec != "" {
		t.Fatalf("invalid snapshot published: %+v", got)
	}
}

func TestCronScheduledMissingProjectRecordsFailure(t *testing.T) {
	cs, _ := newCronProbe(t)
	job := probeJob("gone", "@daily")
	job.Project = "removed"
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	if err := cs.runJob(job.ID, cs.registrationForTest(job.ID), true); !errors.Is(err, ErrCronProjectNotFound) {
		t.Fatalf("scheduled missing project: %v", err)
	}
	got := readCronSnapshot(t, cs.store)[job.ID]
	if got.LastRun.IsZero() || !strings.Contains(got.LastError, job.Project) || !got.LastStartedAt.IsZero() {
		t.Fatalf("missing project should record failure without claiming a start: %+v", got)
	}
}

func TestCronPayloadAtomicEditAndUnrelatedReload(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	a, b := probeJob("a", "@daily"), probeJob("b", "@daily")
	for _, job := range []*CronJob{a, b} {
		if err := cs.AddJob(job); err != nil {
			t.Fatal(err)
		}
	}
	entry := cs.registrationForTest(a.ID)
	if err := cs.UpdateJob(a.ID, "exec", "echo blocked"); err == nil {
		t.Error("editing exec left a conflicting prompt in the same job")
	}
	if entry == nil || entry != cs.registrationForTest(a.ID) || store.Get(a.ID).Exec != "" || readCronSnapshot(t, store)[a.ID].Exec != "" {
		t.Fatal("rejected edit changed registration, memory or disk")
	}
	b.Description = "edited externally"
	writeCronSnapshot(t, store, store.Get(a.ID), b)
	if err := cs.Reload(); err != nil {
		t.Errorf("job A blocked a metadata edit of B: %v", err)
	}
	if err := store.MarkStarted(b.ID, time.Now()); err != nil {
		t.Errorf("job A blocked a start of B: %v", err)
	}
	if err := cs.UpdateJob(a.ID, "prompt", ""); err == nil {
		t.Error("editing away the only payload accepted")
	}
	if err := cs.updateJob(a.ID, map[string]any{"prompt": "", "exec": "echo ok"}, false); err != nil {
		t.Errorf("atomic switch from prompt to command: %v", err)
	}
	if got := store.Get(a.ID); got.Prompt != "" || got.Exec != "echo ok" {
		t.Fatalf("switch lost: %+v", got)
	}
	if !cs.RemoveJob(a.ID) {
		t.Error("job A blocks deletion")
	}
	if got := store.Get(b.ID); got.Description != b.Description || got.LastStartedAt.IsZero() {
		t.Errorf("job B did not persist metadata and start: %+v", got)
	}
}

func TestCronLegacyPayloadCleanupWithoutBlockingReload(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	legacy := probeJob("legacy", "@hourly")
	legacy.Exec, legacy.SessionMode = "echo old", "reuse"
	if err := store.Add(legacy); err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	other := probeJob("normal", "@daily")
	writeCronSnapshot(t, store, legacy, other)
	if err := cs.Reload(); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkStarted(other.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	store.MarkRun(other.ID, nil)
	if readCronSnapshot(t, store)[other.ID].LastRun.IsZero() {
		t.Fatal("legacy task blocked completion")
	}
	if err := cs.DisableJob(legacy.ID); err != nil {
		t.Fatal(err)
	}
	if err := cs.UpdateJob(legacy.ID, "exec", ""); err != nil {
		t.Fatal(err)
	}
	if err := cs.UpdateJob(legacy.ID, "prompt", "new prompt"); err != nil {
		t.Fatal(err)
	}
	if err := cs.EnableJob(legacy.ID); err == nil {
		t.Fatal("legacy policy not checked")
	}
	if !cs.RemoveJob(legacy.ID) || cs.Store().Get(other.ID) == nil {
		t.Fatal("cleanup blocked")
	}
}

func TestCronEditEqualTargetKeepsSnapshotPrivate(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	job := probeJob("private", "@daily")
	job.QueueDispatch = true
	target := CronTarget{Instance: "instance", Project: "project", SessionKey: "test:key"}
	job.PrimaryExecutor = &target
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	equal := target
	if err := cs.UpdateJob(job.ID, "primary_executor", &equal); err != nil {
		t.Fatal(err)
	}
	equal.SessionKey = ""
	if got := store.Get(job.ID).PrimaryExecutor; got == nil || *got != target {
		t.Errorf("caller changed live target: %+v", got)
	}
	if err := store.MarkStarted(job.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := readCronSnapshot(t, store)[job.ID].PrimaryExecutor; got == nil || *got != target {
		t.Errorf("caller changed persisted target: %+v", got)
	}
	if err := cs.UpdateJob(job.ID, "primary_executor", (*CronTarget)(nil)); err != nil || store.Get(job.ID).PrimaryExecutor != nil {
		t.Fatalf("typed nil should clear the target: %v", err)
	}
}

func TestCronColdStartWaitsForValidFile(t *testing.T) {
	dir := t.TempDir()
	initial, err := NewCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(initial.path, []byte("["), 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := NewCronStore(dir)
	if err != nil || store == nil {
		t.Fatalf("no store available to watch for a repair: %v", err)
	}
	cs := NewCronScheduler(store)
	cs.reloadInterval = 20 * time.Millisecond
	if err := cs.Start(); err != nil {
		t.Fatal(err)
	}
	defer cs.Stop()
	if err := cs.AddJob(probeJob("blocked", "@daily")); err == nil {
		t.Fatal("bad file overwritten")
	}
	if raw, err := os.ReadFile(store.path); err != nil || string(raw) != "[" {
		t.Fatalf("bad file lost: %s %v", raw, err)
	}
	job := probeJob("repaired", "@daily")
	writeCronSnapshot(t, store, job)
	awaitCron(t, "register repaired jobs.json", func() bool { return !cs.NextRun(job.ID).IsZero() })
	if jobs := cs.Store().List(); len(jobs) != 1 || jobs[0].ID != job.ID {
		t.Fatalf("recovered wrong tasks: %+v", jobs)
	}
}

func TestCronReloadRejectsUnencodableTime(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(store)
	good := probeJob("good", "@daily")
	if err := cs.AddJob(good); err != nil {
		t.Fatal(err)
	}
	entry := cs.registrationForTest(good.ID)
	for _, field := range []string{"created_at", "last_started_at", "last_run"} {
		raw := []byte(fmt.Sprintf(`[{"id":"replacement","project":"probe","session_key":"test:k","prompt":"x","enabled":true,"cron_expr":"@daily","session_mode":"new_per_run","%s":"2027-01-01T00:00:00+24:00"}]`, field))
		if err := os.WriteFile(store.path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := cs.Reload(); err == nil {
			t.Errorf("published unencodable %s", field)
		}
		if cs.registrationForTest(good.ID) != entry || store.Get(good.ID) == nil || store.Get("replacement") != nil {
			t.Errorf("invalid %s replaced the last valid snapshot", field)
		}
		if _, err := json.Marshal(store.List()); err != nil {
			t.Errorf("list no longer encodes: %v", err)
		}
	}
}
