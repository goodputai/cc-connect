package core

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

const (
	scheduledSelfKey  = "feishu:oc_pdr:ou_self"
	scheduledOtherKey = "feishu:oc_pdr:ou_other_bot"
)

func scheduledEngineFixture(t *testing.T, name string, keys ...string) *Engine {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sessions.json")
	store := NewSessionManager(path)
	for _, key := range keys {
		store.GetOrCreateActive(key)
	}
	// A new engine has the registrations from disk and no live backend.
	e := NewEngine(name, &stubAgent{}, nil, path, LangEnglish)
	t.Cleanup(e.cancel)
	if len(e.ActiveSessionKeys()) != 0 {
		t.Fatal("expected a cold engine")
	}
	return e
}

func scheduledAPIFixture(t *testing.T, engines map[string]*Engine) (*APIServer, string) {
	t.Helper()
	dir := t.TempDir()
	api, err := NewAPIServer(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = api.listener.Close(); api.Stop() })
	cron, err := NewCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	timer, err := NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	api.SetCronScheduler(NewCronScheduler(cron))
	api.SetTimerScheduler(NewTimerScheduler(timer))
	t.Cleanup(api.cron.Stop)
	t.Cleanup(api.timer.Stop)
	for name, engine := range engines {
		api.RegisterEngine(name, engine)
	}
	return api, dir
}

func scheduledRequest(t *testing.T, handler http.Handler, method, path string, data map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(method, path, bytes.NewReader(body)))
	return w
}

func scheduledAddBody(project, key string) map[string]any {
	return map[string]any{"project": project, "session_key": key, "prompt": "status check", "delay": "2h", "cron_expr": "0 9 * * *"}
}

func assertScheduledStoresEmpty(t *testing.T, api *APIServer, dir string) {
	t.Helper()
	if c, timer := len(api.cron.Store().List()), len(api.timer.Store().List()); c != 0 || timer != 0 {
		t.Fatalf("rejected request wrote in-memory jobs: cron=%d timer=%d", c, timer)
	}
	cron, err := NewCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	timer, err := NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(cron.List()) != 0 || len(timer.List()) != 0 {
		t.Fatal("rejected request persisted a job")
	}
}

func TestScheduledAddRejectsOtherBotInKnownGroup(t *testing.T) {
	for _, name := range []string{"cron", "timer"} {
		t.Run(name, func(t *testing.T) {
			self := scheduledEngineFixture(t, "self", scheduledSelfKey)
			other := scheduledEngineFixture(t, "other", scheduledOtherKey)
			api, dir := scheduledAPIFixture(t, map[string]*Engine{"self": self, "other": other})
			for _, key := range []string{scheduledOtherKey, "  " + scheduledOtherKey + "  "} {
				w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody("self", key))
				if w.Code != http.StatusBadRequest {
					t.Fatalf("foreign bot session_key was accepted: HTTP %d, %s", w.Code, w.Body)
				}
				if body := w.Body.String(); !strings.Contains(body, "suffix is not registered") || !strings.Contains(body, scheduledSelfKey) {
					t.Fatalf("HTTP 400 missing the same-group registered key: %s", body)
				}
				assertScheduledStoresEmpty(t, api, dir)
			}
		})
	}
}

func TestScheduledAddResolvesRegisteredSession(t *testing.T) {
	const topic = "feishu:oc_pdr:thread:omt_registered"
	const shared = "feishu:oc_pdr"
	cases := []struct {
		name, project, key, want string
		known                    []string
	}{
		{name: "sole persisted key", project: "self", known: []string{scheduledSelfKey}, want: scheduledSelfKey},
		{name: "sole project and key", known: []string{scheduledSelfKey}, want: scheduledSelfKey},
		{name: "explicit persisted key", project: "self", known: []string{scheduledSelfKey}, key: scheduledSelfKey, want: scheduledSelfKey},
		{name: "known topic", project: "self", known: []string{scheduledSelfKey, topic}, key: topic, want: topic},
		{name: "thread child", project: "self", known: []string{shared}, key: "feishu:oc_pdr:thread:omt_new", want: "feishu:oc_pdr:thread:omt_new"},
		{name: "root child", project: "self", known: []string{scheduledSelfKey}, key: "feishu:oc_pdr:root:om_new", want: "feishu:oc_pdr:root:om_new"},
		{name: "new group", project: "self", known: []string{scheduledSelfKey}, key: "feishu:oc_new:ou_user", want: "feishu:oc_new:ou_user"},
		{name: "private route", project: "self", known: []string{scheduledSelfKey}, key: "feishu:ou_user:ou_user", want: "feishu:ou_user:ou_user"},
		{name: "custom route", project: "self", known: []string{scheduledSelfKey}, key: "custom", want: "custom"},
		{name: "unambiguous shared group", project: "self", known: []string{shared}, want: shared},
	}
	for _, name := range []string{"cron", "timer"} {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				e := scheduledEngineFixture(t, "self", tc.known...)
				api, _ := scheduledAPIFixture(t, map[string]*Engine{"self": e})
				w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody(tc.project, tc.key))
				var job struct {
					Project    string `json:"project"`
					SessionKey string `json:"session_key"`
				}
				if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &job) != nil ||
					job.Project != "self" || job.SessionKey != tc.want {
					t.Fatalf("creation = HTTP %d %s, want self and %q", w.Code, w.Body, tc.want)
				}
			})
		}
	}
}

func TestScheduledAddRejectsUnknownOrAmbiguousBinding(t *testing.T) {
	const foreign = "other-platform:foreign-chat"
	const foreignTopic = "feishu:oc_pdr:thread:omt_other_project"
	for _, name := range []string{"cron", "timer"} {
		for _, tc := range []struct{ name, project, key, want string }{
			{"foreign exact key", "self", foreign, "registered to project \"other\""},
			{"foreign registered topic", "self", foreignTopic, "registered to project \"other\""},
			{"unknown project with key", "missing", scheduledSelfKey, "unknown project \"missing\""},
			{"unknown project without key", "missing", "", "unknown project \"missing\""},
			{"ambiguous project", "", scheduledSelfKey, "project is required"},
			{"ambiguous key", "self", "", "has multiple registered session keys"},
			{"malformed topic derivative", "self", "feishu:oc_pdr:thread:ou_other_bot", scheduledSelfKey},
			{"malformed root derivative", "self", "feishu:oc_pdr:root:om_root:ou_other_bot", scheduledSelfKey},
			{"no registered keys", "empty", "", "session_key is required"},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				self := scheduledEngineFixture(t, "self", scheduledSelfKey, "feishu:oc_other:ou_self")
				other := scheduledEngineFixture(t, "other", foreign, foreignTopic)
				empty := scheduledEngineFixture(t, "empty")
				api, dir := scheduledAPIFixture(t, map[string]*Engine{"self": self, "other": other, "empty": empty})
				w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody(tc.project, tc.key))
				if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), tc.want) {
					t.Fatalf("binding = HTTP %d %s, want HTTP 400 containing %q", w.Code, w.Body, tc.want)
				}
				assertScheduledStoresEmpty(t, api, dir)
			})
		}
	}
}

func TestScheduledAddUsesUnloadedWorkspaceRegistration(t *testing.T) {
	for _, name := range []string{"cron", "timer"} {
		t.Run(name, func(t *testing.T) {
			e := scheduledEngineFixture(t, "self")
			path := filepath.Join(filepath.Dir(e.sessions.StorePath()), "self_ws_deadbeef.json")
			NewSessionManager(path).GetOrCreateActive(scheduledSelfKey)
			if e.workspacePool != nil || len(e.queueSessionSnapshot()) != 0 {
				t.Fatal("expected workspace metadata without an initialized workspace")
			}
			api, dir := scheduledAPIFixture(t, map[string]*Engine{"self": e})
			w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody("self", scheduledOtherKey))
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), scheduledSelfKey) {
				t.Fatalf("cold workspace ignored: HTTP %d %s", w.Code, w.Body)
			}
			assertScheduledStoresEmpty(t, api, dir)
			w = scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody("self", ""))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), scheduledSelfKey) {
				t.Fatalf("failed to auto-bind cold workspace key: HTTP %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestScheduledAddUsesCanonicalLiveWorkspaceKey(t *testing.T) {
	e := scheduledEngineFixture(t, "self")
	e.interactiveStates["/workspace:"+scheduledSelfKey] = &interactiveState{
		platform: &stubPlatformEngine{n: "feishu"}, rotationRouteKey: scheduledSelfKey,
	}
	api, _ := scheduledAPIFixture(t, map[string]*Engine{"self": e})
	for _, name := range []string{"cron", "timer"} {
		w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody("self", ""))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), scheduledSelfKey) ||
			strings.Contains(w.Body.String(), "/workspace:") {
			t.Fatalf("live workspace binding = HTTP %d %s", w.Code, w.Body)
		}
	}
}

func TestScheduledCronBindingEditValidatesCandidate(t *testing.T) {
	const otherProjectKey = "feishu:oc_other:ou_beta"
	self := scheduledEngineFixture(t, "self", scheduledSelfKey)
	other := scheduledEngineFixture(t, "other", otherProjectKey)
	api, _ := scheduledAPIFixture(t, map[string]*Engine{"self": self, "other": other})
	mgmt := NewManagementServer(0, "", nil)
	mgmt.RegisterEngine("self", self)
	mgmt.RegisterEngine("other", other)
	mgmt.SetCronScheduler(api.cron)

	bad := scheduledRequest(t, http.HandlerFunc(mgmt.handleCron), http.MethodPost, "/api/v1/cron", scheduledAddBody("self", scheduledOtherKey))
	if bad.Code != http.StatusBadRequest || !strings.Contains(bad.Body.String(), scheduledSelfKey) {
		t.Fatalf("management accepted a foreign bot: HTTP %d %s", bad.Code, bad.Body)
	}
	created := scheduledRequest(t, http.HandlerFunc(mgmt.handleCron), http.MethodPost, "/api/v1/cron", scheduledAddBody("self", scheduledSelfKey))
	if created.Code != http.StatusOK {
		t.Fatalf("create: HTTP %d %s", created.Code, created.Body)
	}
	job := api.cron.Store().List()[0]
	for _, tc := range []struct{ field, value, hint string }{
		{"session_key", scheduledOtherKey, scheduledSelfKey},
		{"project", "other", "registered to project \"self\""},
		{"project", "missing", "unknown project"},
	} {
		w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/edit",
			map[string]any{"id": job.ID, "field": tc.field, "value": tc.value})
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), tc.hint) {
			t.Fatalf("edit %s: HTTP %d %s", tc.field, w.Code, w.Body)
		}
	}
	path := "/api/v1/cron/" + job.ID
	w := scheduledRequest(t, http.HandlerFunc(mgmt.handleCronByID), http.MethodPatch, path,
		map[string]any{"session_key": scheduledOtherKey, "queue_dispatch": true, "description": "must not change"})
	if updated := api.cron.Store().Get(job.ID); w.Code != http.StatusBadRequest || updated.SessionKey != scheduledSelfKey ||
		updated.Project != "self" || updated.QueueDispatch || updated.Description != "" {
		t.Fatalf("rejected update changed the job: HTTP %d %+v %s", w.Code, updated, w.Body)
	}
	w = scheduledRequest(t, http.HandlerFunc(mgmt.handleCronByID), http.MethodPatch, path,
		map[string]any{"project": "other", "session_key": otherProjectKey})
	if updated := api.cron.Store().Get(job.ID); w.Code != http.StatusOK || updated.Project != "other" || updated.SessionKey != otherProjectKey {
		t.Fatalf("valid paired rebind failed: HTTP %d %+v %s", w.Code, updated, w.Body)
	}
}
