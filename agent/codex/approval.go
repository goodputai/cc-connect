package codex

import (
	"encoding/json"
	"errors"
	"github.com/chenhg5/cc-connect/core"
	"time"
)

// The protocol may recycle an RPC ID. Keep the object on the event so a
// delayed click and a timeout can never claim a successor with the same ID.
type approval struct {
	session  *appServerSession
	id, turn string
	raw      json.RawMessage
	retired  chan struct{}
	timer    *time.Timer
	encode   func(core.PermissionResult) any
}

func (a *approval) Retired() <-chan struct{} { return a.retired }

func (a *approval) write(r core.PermissionResult) error {
	err := a.session.writeJSONWithTimeout("approval", map[string]any{"jsonrpc": "2.0", "id": a.raw, "result": a.encode(r)}, appServerRequestTimeout)
	if err != nil {
		a.session.stopTransport(err)
	}
	return err
}

func (a *approval) claim(retire bool) bool {
	s := a.session
	s.approvalsMu.Lock()
	defer s.approvalsMu.Unlock()
	if s.pendingApprovals[a.id] != a {
		return false
	}
	delete(s.pendingApprovals, a.id)
	a.timer.Stop()
	if retire {
		close(a.retired)
	}
	return true
}
func (a *approval) Respond(r core.PermissionResult) error {
	if !a.claim(false) {
		return errors.New("codex: stale approval")
	}
	return a.write(r)
}
func (s *appServerSession) RespondPermission(id string, r core.PermissionResult) error {
	s.approvalsMu.Lock()
	a := s.pendingApprovals[id]
	s.approvalsMu.Unlock()
	if a == nil {
		return errors.New("codex: no pending approval")
	}
	return a.Respond(r)
}

func (s *appServerSession) offerApproval(id, params json.RawMessage, event core.Event, encode func(core.PermissionResult) any) {
	var binding struct{ ThreadID, TurnID string }
	valid := json.Unmarshal(params, &binding) == nil
	a := &approval{session: s, id: string(id), raw: id, encode: encode, retired: make(chan struct{})}
	s.pendingMu.Lock()
	s.stateMu.Lock()
	a.turn = s.currentTurn
	s.stateMu.Unlock()
	valid = valid && !s.transportEnded && !s.sealed && a.turn != "" && s.CurrentSessionID() != "" &&
		(binding.ThreadID == "" || s.ownsThread(binding.ThreadID)) && (binding.TurnID == "" || binding.TurnID == a.turn)
	s.approvalsMu.Lock()
	if s.pendingApprovals == nil {
		s.pendingApprovals = make(map[string]*approval)
	}
	if s.pendingApprovals[a.id] != nil {
		valid = false
	}
	if valid {
		s.pendingApprovals[a.id] = a
		a.timer = time.AfterFunc(5*time.Minute, func() {
			if a.claim(true) {
				_ = a.write(core.PermissionResult{Behavior: "deny"})
			}
		})
	}
	s.approvalsMu.Unlock()
	s.pendingMu.Unlock()
	if !valid {
		denyApprovals([]*approval{a})
		return
	}
	event.Permission = a
	s.flushPendingAsThinking()
	s.emit(event)
}

// Called at the terminal boundary, before admitting another turn.
func (s *appServerSession) retireApprovals(turn string) []*approval {
	s.approvalsMu.Lock()
	defer s.approvalsMu.Unlock()
	var retire []*approval
	for id, a := range s.pendingApprovals {
		if turn != "" && a.turn != turn {
			continue
		}
		delete(s.pendingApprovals, id)
		a.timer.Stop()
		close(a.retired)
		retire = append(retire, a)
	}
	return retire
}
func denyApprovals(items []*approval) {
	for _, a := range items {
		go a.write(core.PermissionResult{Behavior: "deny"})
	}
}
func (s *appServerSession) rejectPendingApprovals(error) { s.retireApprovals("") }
