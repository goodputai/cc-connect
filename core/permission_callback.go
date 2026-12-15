package core

import (
	"crypto/rand"
	"encoding/base64"
	"strconv"
	"strings"
)

func permissionNonce() string {
	var b [12]byte
	rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}
func permissionData(data string, nonce []string) string {
	if len(nonce) == 0 {
		return data
	}
	return data + ":" + nonce[0]
}

func retiredSignal(lease PermissionLease) <-chan struct{} {
	if lease != nil {
		return lease.Retired()
	}
	return nil
}
func permissionExpired(lease PermissionLease) bool {
	select {
	case <-retiredSignal(lease):
		return true
	default:
		return false
	}
}
func respondToRequest(as AgentSession, id string, lease PermissionLease, result PermissionResult) error {
	if lease != nil {
		return lease.Respond(result)
	}
	return as.RespondPermission(id, result)
}

// Pending requests on the main session, timers, queue and cron all share a
// platform route. Match a single nonce and its original canonical route.
func (e *Engine) findPermission(route, platform, content string) (*interactiveState, *pendingPermission) {
	parts := strings.Split(content, ":")
	if len(parts) < 3 || len(content) > 64 {
		return nil, nil
	}
	nonce := parts[len(parts)-1]
	if len(nonce) != 16 {
		return nil, nil
	}
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	var found *interactiveState
	var pending *pendingPermission
	for _, s := range e.interactiveStates {
		if s == nil {
			continue
		}
		s.mu.Lock()
		p := s.pending
		ok := p != nil && p.nonce == nonce && p.route == route && p.platform == platform && !permissionExpired(p.lease)
		s.mu.Unlock()
		if ok {
			if pending != nil {
				return nil, nil
			}
			found, pending = s, p
		}
	}
	return found, pending
}

func (p *pendingPermission) decodeAction(content string) (string, bool) {
	fields := strings.Split(content, ":")
	if len(fields) < 3 || fields[len(fields)-1] != p.nonce || p.nonce == "" {
		return "", false
	}
	if len(p.Questions) == 0 {
		if len(fields) != 3 || fields[0] != "perm" {
			return "", false
		}
		switch fields[1] {
		case "allow", "deny":
			return fields[1], true
		case "allow_all":
			return "allow all", true
		}
		return "", false
	}
	if len(fields) != 4 || fields[0] != "askq" || p.CurrentQuestion < 0 || p.CurrentQuestion >= len(p.Questions) || fields[1] != strconv.Itoa(p.CurrentQuestion) {
		return "", false
	}
	idx, err := strconv.Atoi(fields[2])
	if err != nil || idx < 1 || idx > len(p.Questions[p.CurrentQuestion].Options) || fields[2] != strconv.Itoa(idx) {
		return "", false
	}
	return fields[2], true
}
