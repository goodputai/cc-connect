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

type scheduledTestPlatform struct {
	stubPlatformEngine
}

func (p *scheduledTestPlatform) ScheduledSessionGroup(key string) (string, bool) {
	platform, chat, suffix := ParseSessionKey(key)
	if platform != p.Name() || !strings.HasPrefix(chat, platform+":oc_") {
		return "", false
	}
	topic := (strings.HasPrefix(suffix, "thread:omt_") || strings.HasPrefix(suffix, "root:om_")) &&
		strings.Count(suffix, ":") == 1
	return chat, topic
}

func scheduledEngineFixture(t *testing.T, name string, keys ...string) *Engine {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sessions.json")
	store := NewSessionManager(path)
	for _, key := range keys {
		store.GetOrCreateActive(key)
	}
	// A new engine has the registrations from disk and no live backend.
	platforms := []Platform{
		&scheduledTestPlatform{stubPlatformEngine{n: "feishu"}},
		&stubPlatformEngine{n: "other-platform"},
	}
	e := NewEngine(name, &stubAgent{}, platforms, path, LangEnglish)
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
	return map[string]any{"project": project, "session_key": key, "prompt": "status check", "delay": "2h", "cron_expr": "0 9 * * *", "session_mode": "new_per_run"}
}

func assertScheduledStoresEmpty(t *testing.T, api *APIServer, dir string) {
	t.Helper()
	cron, err := NewCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	timer, err := NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if c, n := len(cron.List()), len(timer.List()); c != 0 || n != 0 {
		t.Errorf("rejected request persisted jobs: cron=%d timer=%d", c, n)
	}
	if c, n := len(api.cron.Store().List()), len(api.timer.Store().List()); c != 0 || n != 0 {
		t.Errorf("rejected request wrote in-memory jobs: cron=%d timer=%d", c, n)
	}
}

func TestScheduledAddRejectsOtherBotInKnownGroup(t *testing.T) {
	for _, name := range []string{"cron", "timer"} {
		for _, scope := range []string{"cross_instance", "same_instance", "known_p2p"} {
			t.Run(name+"/"+scope, func(t *testing.T) {
				selfKey, otherKey := scheduledSelfKey, scheduledOtherKey
				if scope == "known_p2p" {
					selfKey, otherKey = "feishu:oc_p2p:ou_user", "feishu:oc_p2p:ou_other"
				}
				engines := map[string]*Engine{"self": scheduledEngineFixture(t, "self", selfKey)}
				if scope == "same_instance" {
					engines["other"] = scheduledEngineFixture(t, "other", otherKey)
				}
				api, dir := scheduledAPIFixture(t, engines)
				for _, key := range []string{otherKey, "  " + otherKey + "  "} {
					w := scheduledRequest(t, api.mux, http.MethodPost, "/"+name+"/add", scheduledAddBody("self", key))
					if w.Code != http.StatusBadRequest {
						t.Errorf("foreign session_key was accepted: HTTP %d, %s", w.Code, w.Body)
						assertScheduledStoresEmpty(t, api, dir)
						return
					}
					if body := w.Body.String(); !strings.Contains(body, "suffix is not registered") || !strings.Contains(body, selfKey) {
						t.Fatalf("HTTP 400 missing the registered key: %s", body)
					}
					assertScheduledStoresEmpty(t, api, dir)
				}
			})
		}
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
		{name: "new p2p", project: "self", known: []string{scheduledSelfKey}, key: "feishu:oc_p2p:ou_user", want: "feishu:oc_p2p:ou_user"},
		{name: "private synthetic route", project: "self", known: []string{scheduledSelfKey}, key: "feishu:ou_user:ou_user", want: "feishu:ou_user:ou_user"},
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

func TestScheduledAddSkipsSideStatesAndNormalizesWorkspace(t *testing.T) {
	for _, name := range []string{"cron", "timer"} {
		for _, tc := range []struct {
			name  string
			known []string
			live  []string
			want  bool
		}{
			{name: "workspace_placeholder", live: []string{"/srv/repo:" + scheduledSelfKey}, want: true},
			{name: "workspace_and_store", known: []string{scheduledSelfKey}, live: []string{"/srv/repo:" + scheduledSelfKey}, want: true},
			{name: "plain_live_key", live: []string{scheduledSelfKey}, want: true},
			{name: "cron_side", live: []string{scheduledSelfKey, scheduledSelfKey + "#cron:job1"}, want: true},
			{name: "timer_side", known: []string{scheduledSelfKey}, live: []string{"/srv/repo:" + scheduledSelfKey + "#timer:t1"}, want: true},
			{name: "side_only", live: []string{scheduledSelfKey + "#cron:job1"}},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				e := scheduledEngineFixture(t, "self", tc.known...)
				for _, key := range tc.live {
					e.ensureInteractiveStateForQueueing(key, e.platforms[0], nil)
				}
				api, dir := scheduledAPIFixture(t, map[string]*Engine{"self": e})
				path := "/" + name + "/add"
				if tc.want {
					w := scheduledRequest(t, api.mux, http.MethodPost, path, scheduledAddBody("self", scheduledOtherKey))
					if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), scheduledSelfKey) ||
						strings.Contains(w.Body.String(), "/srv/repo:") || strings.Contains(w.Body.String(), "#cron:") ||
						strings.Contains(w.Body.String(), "#timer:") {
						t.Errorf("other suffix = HTTP %d %s; want 400 with only the canonical key", w.Code, w.Body)
					}
				}
				w := scheduledRequest(t, api.mux, http.MethodPost, path, scheduledAddBody("self", ""))
				if !tc.want {
					if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "session_key is required") {
						t.Errorf("only side sessions = HTTP %d %s; want 400 requiring an explicit key", w.Code, w.Body)
					}
					assertScheduledStoresEmpty(t, api, dir)
					return
				}
				var job struct {
					SessionKey string `json:"session_key"`
				}
				if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &job) != nil || job.SessionKey != scheduledSelfKey {
					t.Fatalf("default binding = HTTP %d %s; want %q", w.Code, w.Body, scheduledSelfKey)
				}
			})
		}
	}
}

func TestScheduledAddUsesExactOwnershipWithoutClassifier(t *testing.T) {
	const known = "other-platform:oc_chat:alice"
	const unknown = "other-platform:oc_chat:bob"
	const foreign = "other-platform:oc_chat:carol"
	for _, name := range []string{"cron", "timer"} {
		t.Run(name, func(t *testing.T) {
			api, dir := scheduledAPIFixture(t, map[string]*Engine{
				"self":  scheduledEngineFixture(t, "self", known),
				"other": scheduledEngineFixture(t, "other", foreign),
			})
			path := "/" + name + "/add"
			w := scheduledRequest(t, api.mux, http.MethodPost, path, scheduledAddBody("self", foreign))
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "registered to project \"other\"") {
				t.Fatalf("foreign exact key = HTTP %d %s; want ownership error", w.Code, w.Body)
			}
			assertScheduledStoresEmpty(t, api, dir)
			w = scheduledRequest(t, api.mux, http.MethodPost, path, scheduledAddBody("self", unknown))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), unknown) {
				t.Fatalf("unclassified platform key = HTTP %d %s; want success", w.Code, w.Body)
			}
		})
	}
}

func TestScheduledCronEditUsesProjectLanguage(t *testing.T) {
	e := scheduledEngineFixture(t, "self", scheduledSelfKey)
	e.i18n.SetLang(LangChinese)
	api, _ := scheduledAPIFixture(t, map[string]*Engine{"self": e})
	w := scheduledRequest(t, api.mux, http.MethodPost, "/cron/add", scheduledAddBody("self", scheduledSelfKey))
	if w.Code != http.StatusOK {
		t.Fatalf("create cron = HTTP %d %s", w.Code, w.Body)
	}
	job := api.cron.Store().List()[0]
	w = scheduledRequest(t, api.mux, http.MethodPost, "/cron/edit",
		map[string]any{"id": job.ID, "field": "session_key", "value": " "})
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "必须指定 session_key") {
		t.Fatalf("empty edit = HTTP %d %s; want Chinese required-key error", w.Code, w.Body)
	}
	if got := api.cron.Store().Get(job.ID).SessionKey; got != scheduledSelfKey {
		t.Fatalf("rejected edit set session_key to %q", got)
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
