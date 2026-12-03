package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

type scheduledProjectSessions struct {
	i18n        *I18n
	keys        map[string]struct{}
	classifiers map[string]ScheduledSessionRouteClassifier
}

// scheduledSessions is a point-in-time view of the keys the daemon knows.
// Collect it before touching a job store so validation during an edit does
// not need to acquire engine locks or read session files.
type scheduledSessions map[string]scheduledProjectSessions

func collectScheduledSessions(engines map[string]*Engine) (scheduledSessions, error) {
	result := make(scheduledSessions, len(engines))
	for project, engine := range engines {
		if engine == nil {
			continue
		}
		keys, err := engine.scheduledSessionKeys()
		if err != nil {
			return nil, fmt.Errorf("read session registrations for %q: %w", project, err)
		}
		classifiers := make(map[string]ScheduledSessionRouteClassifier)
		for _, p := range engine.platforms {
			if classifier, ok := p.(ScheduledSessionRouteClassifier); ok {
				classifiers[p.Name()] = classifier
			}
		}
		result[project] = scheduledProjectSessions{i18n: engine.i18n, keys: keys, classifiers: classifiers}
	}
	return result, nil
}

func (s *APIServer) scheduledSessions() (scheduledSessions, error) {
	s.mu.RLock()
	engines := maps.Clone(s.engines)
	s.mu.RUnlock()
	return collectScheduledSessions(engines)
}

func (m *ManagementServer) scheduledSessions() (scheduledSessions, error) {
	m.mu.RLock()
	engines := maps.Clone(m.engines)
	m.mu.RUnlock()
	return collectScheduledSessions(engines)
}

func (e *Engine) scheduledSessionKeys() (map[string]struct{}, error) {
	keys := make(map[string]struct{})
	// The queue executor advertises these same logical keys to the center,
	// including idle sessions loaded from the root or a workspace store.
	for key := range e.queueSessionSnapshot() {
		keys[key] = struct{}{}
	}
	e.interactiveMu.Lock()
	for key, state := range e.interactiveStates {
		// Per-run backends use private map keys and are not session targets.
		if strings.Contains(key, "#cron:") || strings.Contains(key, "#timer:") {
			continue
		}
		state.mu.Lock()
		if state.platform != nil && !state.stopped {
			if state.rotationRouteKey != "" {
				key = state.rotationRouteKey
			} else {
				// A placeholder may only have the workspace-prefixed map key.
				prefix := state.platform.Name() + ":"
				if !strings.HasPrefix(key, prefix) {
					if idx := strings.LastIndex(key, ":"+prefix); idx >= 0 {
						key = key[idx+1:]
					}
				}
			}
			keys[key] = struct{}{}
		}
		state.mu.Unlock()
	}
	e.interactiveMu.Unlock()

	if path := e.sessions.StorePath(); path != "" {
		// Workspace managers are loaded lazily. Recover their registered routes
		// from the same metadata used by SessionManager, without starting a
		// workspace agent or reading its conversation history files.
		dir, prefix := filepath.Dir(path), e.name+"_ws_"
		entries, err := os.ReadDir(dir)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		for _, entry := range entries {
			suffix, ok := strings.CutPrefix(entry.Name(), prefix)
			hash, jsonFile := strings.CutSuffix(suffix, ".json")
			if entry.IsDir() || !ok || !jsonFile || len(hash) != 8 || strings.Trim(hash, "0123456789abcdef") != "" {
				continue
			}
			if err := addWorkspaceScheduleKeys(keys, filepath.Join(dir, entry.Name())); err != nil {
				return nil, err
			}
		}
	}
	return keys, nil
}

func addWorkspaceScheduleKeys(keys map[string]struct{}, path string) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	var meta struct {
		ActiveSession map[string]string `json:"active_session"`
	}
	if err := json.NewDecoder(f).Decode(&meta); err != nil {
		return fmt.Errorf("decode workspace session metadata: %w", err)
	}
	for key, sessionID := range meta.ActiveSession {
		if sessionID != "" && key != "" {
			keys[key] = struct{}{}
		}
	}
	return nil
}

func (s scheduledSessions) resolve(project, key string) (string, string, error) {
	if project == "" && len(s) == 1 {
		for name := range s {
			project = name
		}
	}
	if project == "" {
		return "", "", errors.New(messages[MsgScheduledProjectRequired][LangEnglish])
	}
	target, exists := s[project]
	if !exists {
		return "", "", fmt.Errorf(messages[MsgScheduledUnknownProject][LangEnglish], project)
	}
	if key == "" {
		switch len(target.keys) {
		case 0:
			return "", "", errors.New(target.i18n.T(MsgScheduledSessionRequired))
		case 1:
			for known := range target.keys {
				return project, known, nil
			}
		default:
			return "", "", errors.New(target.i18n.Tf(MsgScheduledAmbiguousSessions, project))
		}
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return "", "", errors.New(target.i18n.T(MsgScheduledSessionRequired))
	}
	if _, known := target.keys[key]; known {
		return project, key, nil
	}

	platform, _, _ := ParseSessionKey(key)
	if classifier := target.classifiers[platform]; classifier != nil {
		chat, independent := classifier.ScheduledSessionGroup(key)
		if chat != "" && !independent {
			var sameChat []string
			for known := range target.keys {
				if group, _ := classifier.ScheduledSessionGroup(known); group == chat {
					sameChat = append(sameChat, known)
				}
			}
			if len(sameChat) != 0 {
				slices.Sort(sameChat)
				return "", "", errors.New(target.i18n.Tf(MsgScheduledSessionSuffix, key, project, chat, strings.Join(sameChat, ", ")))
			}
		}
	}
	var otherProjects []string
	for name, candidate := range s {
		if _, known := candidate.keys[key]; known && name != project {
			otherProjects = append(otherProjects, name)
		}
	}
	if len(otherProjects) != 0 {
		slices.Sort(otherProjects)
		return "", "", errors.New(target.i18n.Tf(MsgScheduledForeignSession, key, strings.Join(otherProjects, ", "), project))
	}

	return project, key, nil
}

func (s scheduledSessions) checkCronBinding(job *CronJob) error {
	if strings.TrimSpace(job.Project) == "" {
		return errors.New(messages[MsgScheduledProjectRequired][LangEnglish])
	}
	if strings.TrimSpace(job.SessionKey) == "" {
		if target, ok := s[job.Project]; ok {
			return errors.New(target.i18n.T(MsgScheduledSessionRequired))
		}
		return errors.New(messages[MsgScheduledSessionRequired][LangEnglish])
	}
	_, key, err := s.resolve(job.Project, job.SessionKey)
	if err == nil {
		job.SessionKey = key
	}
	return err
}
