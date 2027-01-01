package core

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func cronPolicyHandlers(t *testing.T) (*APIServer, http.Handler) {
	t.Helper()
	engine := scheduledEngineFixture(t, "self", scheduledSelfKey)
	api, _ := scheduledAPIFixture(t, map[string]*Engine{"self": engine})
	mgmt := NewManagementServer(0, "", nil)
	mgmt.RegisterEngine("self", engine)
	mgmt.SetCronScheduler(api.cron)
	return api, mgmt.buildHandler(http.NewServeMux())
}

func TestCronAPIPolicyRead(t *testing.T) {
	api, _ := cronPolicyHandlers(t)
	want := DefaultCronPolicy()
	want.MinIntervalMins = 180
	want.AllowlistIDs = []string{"legacy"}
	api.cron.SetPolicy(want)
	w := scheduledRequest(t, api.mux, http.MethodGet, "/cron/policy", nil)
	var got CronPolicy
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("policy = HTTP %d %s, want %+v", w.Code, w.Body, want)
	}
	if w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/policy", nil); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /cron/policy = HTTP %d", w.Code)
	}
	api.SetCronScheduler(nil)
	if w := scheduledRequest(t, api.mux, http.MethodGet, "/cron/policy", nil); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("policy without scheduler = HTTP %d", w.Code)
	}
}

func TestCronAPIPolicyAdd(t *testing.T) {
	for _, path := range []string{"/cron/add", "/api/v1/cron"} {
		t.Run(path, func(t *testing.T) {
			api, mgmt := cronPolicyHandlers(t)
			var handler http.Handler = api.mux
			if path == "/api/v1/cron" {
				handler = mgmt
			}
			body := scheduledAddBody("self", scheduledSelfKey)
			delete(body, "session_mode")
			check := func(status int) {
				t.Helper()
				w := scheduledRequest(t, handler, http.MethodPost, path, body)
				if w.Code != status {
					t.Fatalf("add %+v = HTTP %d %s, want %d", body, w.Code, w.Body, status)
				}
				if status == http.StatusOK && strings.Contains(w.Body.String(), "override_policy") {
					t.Fatalf("override leaked into job: %s", w.Body)
				}
			}
			check(http.StatusBadRequest)
			body["session_mode"], body["cron_expr"] = "new_per_run", "*/10 * * * *"
			check(http.StatusBadRequest)
			body["override_policy"] = "true"
			check(http.StatusBadRequest)
			body["override_policy"], body["session_key"] = true, scheduledOtherKey
			check(http.StatusBadRequest)
			body["session_key"] = scheduledSelfKey
			check(http.StatusOK)
			if jobs := api.cron.Store().List(); len(jobs) != 1 || jobs[0].CronExpr != "*/10 * * * *" {
				t.Fatalf("jobs after explicit override = %+v", jobs)
			}
			if raw, err := os.ReadFile(api.cron.Store().path); err != nil || bytes.Contains(raw, []byte("override_policy")) {
				t.Fatalf("persisted override or unreadable file: %s, %v", raw, err)
			}
		})
	}
}

func TestCronAPIPolicyEdit(t *testing.T) {
	api, _ := cronPolicyHandlers(t)
	job := &CronJob{ID: "daily", Project: "self", SessionKey: scheduledSelfKey, Prompt: "check", CronExpr: "0 9 * * *", SessionMode: "new_per_run", Enabled: true}
	if err := api.cron.AddJob(job); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field           string
		value, override any
		status          int
	}{
		{"cron_expr", "0 * * * *", false, 400},
		{"session_mode", "reuse", false, 400},
		{"enabled", "true", true, 400},
		{"exec", "echo conflict", true, 400},
		{"prompt", "", false, 400},
		{"last_started_at", "2024-01-01T12:00:00Z", true, 400},
		{"CronExpr", "0 * * * *", true, 400},
		{"session_key", scheduledOtherKey, true, 400},
		{"cron_expr", "0 * * * *", "true", 400},
		{"cron_expr", "0 * * * *", true, 200},
		{"cron_expr", "*/5 * * * *", false, 400},
	} {
		body := map[string]any{"id": job.ID, "field": tc.field, "value": tc.value, "override_policy": tc.override}
		w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/edit", body)
		if w.Code != tc.status {
			t.Fatalf("edit %+v = HTTP %d %s, want %d", body, w.Code, w.Body, tc.status)
		}
	}
	if got := api.cron.Store().Get(job.ID); got.CronExpr != "0 * * * *" || got.SessionMode != job.SessionMode || got.SessionKey != scheduledSelfKey {
		t.Fatalf("edit applied unexpected fields: %+v", got)
	}
}

func TestCronAPINonPolicyOverrideAudited(t *testing.T) {
	api, _ := cronPolicyHandlers(t)
	cs := api.cron
	job := probeJob("old", "@hourly")
	if err := cs.addJob(job, true); err != nil {
		t.Fatal(err)
	}
	buf, restore := captureSlog(t)
	defer restore()
	w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/edit", map[string]any{"id": job.ID, "field": "description", "value": "cleanup", "override_policy": true})
	var rec map[string]any
	if w.Code != http.StatusOK || cs.store.Get(job.ID).Description != "cleanup" || json.Unmarshal(buf.Bytes(), &rec) != nil ||
		rec["level"] != "WARN" || rec["id"] != job.ID || !strings.Contains(buf.String(), "override not needed") || strings.Contains(buf.String(), "cleanup") {
		t.Fatalf("response %d, audit %s", w.Code, buf)
	}
}

func TestCronAPIPolicyPatchAtomicAndLegacyCleanup(t *testing.T) {
	api, mgmt := cronPolicyHandlers(t)
	store := api.cron.Store()
	legacy := &CronJob{ID: "legacy", Project: "self", SessionKey: scheduledSelfKey, Prompt: "check", CronExpr: "*/5 * * * *", Enabled: true}
	if err := api.cron.addJob(legacy, true); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/cron/" + legacy.ID
	patch := func(body map[string]any, status int) {
		t.Helper()
		w := scheduledRequest(t, mgmt, http.MethodPatch, path, body)
		if w.Code != status {
			t.Fatalf("patch %+v = HTTP %d %s, want %d", body, w.Code, w.Body, status)
		}
	}
	patch(map[string]any{"enabled": false, "description": "paused"}, http.StatusOK)
	before := store.Get(legacy.ID)
	if before.Enabled || before.Description != "paused" {
		t.Fatalf("failed to pause legacy job: %+v", before)
	}
	raw, err := os.ReadFile(store.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []map[string]any{
		{"enabled": true, "queue_dispatch": true, "description": "partial"},
		{"enabled": true, "override_policy": "true"},
		{"enabled": true, "override_policy": nil},
		{"override_policy": true},
		{"prompt": "", "description": "no payload"},
		{"exec": "echo conflict", "override_policy": true},
		{"session_key": scheduledOtherKey, "override_policy": true, "enabled": true},
		{"last_run": "invalid", "queue_dispatch": true, "override_policy": true},
		{"session_mode": "new_per_run", "cron_expr": "invalid", "override_policy": true, "queue_dispatch": true},
	} {
		patch(invalid, http.StatusBadRequest)
		got, err := os.ReadFile(store.path)
		if err != nil || !bytes.Equal(got, raw) || !reflect.DeepEqual(store.Get(legacy.ID), before) {
			t.Fatalf("failed patch %+v changed disk or memory: %s, %v", invalid, got, err)
		}
	}
	patch(map[string]any{"prompt": "", "exec": "echo ok"}, http.StatusOK)
	patch(map[string]any{"exec": "", "prompt": "check"}, http.StatusOK)
	// Neither field can independently repair both violations.
	patch(map[string]any{"cron_expr": "0 9 * * *", "session_mode": "new_per_run", "enabled": true}, http.StatusOK)
	if got := store.Get(legacy.ID); !got.Enabled || got.CronExpr != "0 9 * * *" || !got.UsesNewSessionPerRun() {
		t.Fatalf("combined repair = %+v", got)
	}
	patch(map[string]any{"cron_expr": "0 * * * *", "override_policy": true}, http.StatusOK)
	patch(map[string]any{"cron_expr": "*/5 * * * *"}, http.StatusBadRequest)
	if w := scheduledRequest(t, mgmt, http.MethodDelete, path, nil); w.Code != http.StatusOK || store.Get(legacy.ID) != nil {
		t.Fatalf("legacy cleanup = HTTP %d %s", w.Code, w.Body)
	}
}

func TestCronAPIPolicyChat(t *testing.T) {
	api, _ := cronPolicyHandlers(t)
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("self", &stubAgent{}, []Platform{p}, "", LangEnglish)
	t.Cleanup(e.cancel)
	e.SetAdminFrom("admin")
	e.SetCronScheduler(api.cron)
	msg := &Message{SessionKey: "test:chat:admin", UserID: "admin", ReplyCtx: "ctx"}
	api.cron.SetDefaultSessionMode("new_per_run")
	store := api.cron.Store()
	for i, sub := range []string{"add", "addexec"} {
		for _, invalid := range []string{"0 9 * * * run", "--session-mode new_per_run */5 * * * * run", "--override-policy 0 9 * * * run"} {
			e.cmdCron(p, msg, strings.Fields(sub+" "+invalid))
			if len(store.List()) != i {
				t.Fatalf("accepted invalid %s %s", sub, invalid)
			}
		}
		e.cmdCron(p, msg, strings.Fields(sub+" --session-mode new_per_run 0 9 * * * echo hi"))
		jobs := store.List()
		if len(jobs) != i+1 || !jobs[i].UsesNewSessionPerRun() || jobs[i].IsShellJob() != (sub == "addexec") {
			t.Fatalf("failed %s, replies %v", sub, p.getSent())
		}
	}
	legacy := &CronJob{ID: "old", Project: "self", SessionKey: msg.SessionKey, Prompt: "check", CronExpr: "*/5 * * * *", LastStartedAt: time.Now(), LastRun: time.Now().Add(-time.Hour)}
	if err := api.cron.addJob(legacy, true); err != nil {
		t.Fatal(err)
	}
	e.executeCardAction("/cron", "enable old", msg.SessionKey)
	if store.Get("old").Enabled {
		t.Fatal("card enabled a non-compliant job")
	}
	e.cmdCron(p, msg, []string{"list"})
	replies := p.getSent()
	for _, text := range []string{replies[len(replies)-1], e.renderCronCard(msg.SessionKey, msg.UserID).RenderText()} {
		if !strings.Contains(text, "Last started:") || !strings.Contains(text, "Last finished:") {
			t.Fatalf("missing separate start and finish times: %s", text)
		}
	}
}

func TestCronPolicyExplicitReuseAndTimeout(t *testing.T) {
	api, mgmt := cronPolicyHandlers(t)
	cs := api.cron
	cs.SetDefaultSessionMode("new_per_run")
	p := DefaultCronPolicy()
	p.RequireNewPerRun = false
	cs.SetPolicy(p)
	body := scheduledAddBody("self", scheduledSelfKey)
	body["session_mode"] = "reuse"
	if w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/add", body); w.Code != http.StatusOK {
		t.Fatal(w.Body)
	}
	job := cs.store.List()[0]
	if cs.UsesNewSession(job) {
		t.Fatal("explicit reuse overridden by global default")
	}
	path := "/api/v1/cron/" + job.ID
	for _, v := range []any{-1, 0.5, 1e24, maxCronTimeoutMins + 1} {
		w := scheduledRequest(t, mgmt, http.MethodPatch, path, map[string]any{"timeout_mins": v, "description": "invalid", "override_policy": true})
		if w.Code != http.StatusBadRequest || cs.store.Get(job.ID).TimeoutMins != nil {
			t.Fatalf("invalid timeout %v: %d %s", v, w.Code, w.Body)
		}
	}
	for _, mode := range []string{"new-per-run", "reuse"} {
		if err := cs.UpdateJob(job.ID, "session_mode", mode); err != nil {
			t.Fatal(err)
		}
		if got := cs.UsesNewSession(readCronSnapshot(t, cs.store)[job.ID]); got != (mode != "reuse") {
			t.Fatalf("mode %s new=%t", mode, got)
		}
	}
}

func TestCronDeleteConflictIsNotMissing(t *testing.T) {
	api, mgmt := cronPolicyHandlers(t)
	cs := api.cron
	job := probeJob("keep", "@daily")
	if err := cs.AddJob(job); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cs.store.path, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/del", map[string]any{"id": job.ID}); w.Code != http.StatusConflict {
		t.Fatal(w.Code)
	}
	if w := scheduledRequest(t, mgmt, http.MethodDelete, "/api/v1/cron/"+job.ID, nil); w.Code != http.StatusConflict || cs.store.Get(job.ID) == nil {
		t.Fatal(w.Code)
	}
}

func TestCronChatRejectsInvalidModesAndReportsStorageErrors(t *testing.T) {
	for _, lang := range []Language{LangEnglish, LangChinese, LangTraditionalChinese, LangJapanese, LangSpanish} {
		t.Run(string(lang), func(t *testing.T) {
			api, _ := cronPolicyHandlers(t)
			store := api.cron.Store()
			p := &stubPlatformEngine{n: "test"}
			e := NewEngine("self", &stubAgent{}, []Platform{p}, "", lang)
			t.Cleanup(e.cancel)
			e.SetAdminFrom("admin")
			e.SetCronScheduler(api.cron)
			send := func(command, want string) {
				t.Helper()
				p.clearSent()
				e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: "test:chat:admin", UserID: "admin", ReplyCtx: "ctx", Content: "/cron " + command})
				if got := p.getSent(); len(got) != 1 || got[0] != want || strings.Contains(got[0], store.path) {
					t.Errorf("%s: got %q, want %q", command, got, want)
				}
			}
			for sub, usage := range map[string]MsgKey{"add": MsgCronAddUsage, "addexec": MsgCronAddExecUsage} {
				send(sub+" --session-mode bad 0 9 * * * task", messages[MsgCronInvalidSessionMode][lang]+"\n"+e.i18n.T(usage))
				send(sub+" --session-mode new_per_run 99 9 * * * task", messages[MsgCronInvalidExpr][lang]+"\n"+e.i18n.T(usage))
			}
			if len(store.List()) != 0 {
				t.Fatal("invalid cron request created a job")
			}
			job := probeJob("keep", "@daily")
			if err := api.cron.AddJob(job); err != nil {
				t.Fatal(err)
			}
			send("mute keep", e.i18n.Tf(MsgCronMuted, job.ID))
			if !store.Get(job.ID).Mute {
				t.Fatal("mute did not persist")
			}
			commands := []string{"mute", "unmute", "enable", "disable", "del", "exec"}
			for _, sub := range commands {
				send(sub+" missing", e.i18n.Tf(MsgCronNotFound, "missing"))
			}
			bad := probeJob("external", "invalid")
			writeCronSnapshot(t, store, store.Get(job.ID), bad)
			send("unmute keep", messages[MsgCronStorageError][lang])
			if err := os.WriteFile(store.path, []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
			for _, sub := range commands {
				send(sub+" keep", messages[MsgCronStorageError][lang])
			}
			if got := store.Get(job.ID); got == nil || !got.Mute || !got.Enabled || !got.LastStartedAt.IsZero() {
				t.Fatalf("failed write altered job: %+v", got)
			}
		})
	}
}
