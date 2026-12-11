package core

import (
	"errors"
	"fmt"
	"slices"
)

func (c *queueCenter) validateWaitsLocked(id string, waits *queueWaits) error {
	if waits != nil && waits.Text != "" {
		return errors.New("waits_on must contain item IDs")
	}
	deps := waits.dependencies()
	for _, dep := range deps {
		if dep == id {
			return errors.New("an item cannot wait on itself")
		}
		other := c.items[dep]
		if other == nil {
			return fmt.Errorf("dependency %q does not exist", dep)
		}
		if other.Status == queueStatusCancelled {
			return fmt.Errorf("dependency %q is cancelled", dep)
		}
	}

	// Walk through existing edges, including any cycles from older stores.
	seen := make(map[string]bool)
	pending := slices.Clone(deps)
	for len(pending) > 0 {
		last := len(pending) - 1
		dep := pending[last]
		pending = pending[:last]
		if dep == id {
			return errors.New("waits_on would create a dependency cycle")
		}
		if seen[dep] {
			continue
		}
		seen[dep] = true
		if other := c.items[dep]; other != nil {
			pending = append(pending, other.WaitsOn.dependencies()...)
			pending = append(pending, other.LinearOrder...)
		}
	}
	return nil
}

func queueDependencyOwner(it *queueItem, views map[string]queueView) *queueSource {
	if queueTargetValid(it.Source) {
		return it.Source
	}
	if it.Owner == "" {
		return nil
	}
	// Owner is free-form on board items. Route it only when it uniquely
	// identifies a session in the fleet.
	var owner *queueSource
	for instance, view := range views {
		for _, session := range view.Sessions {
			if session.SessionKey == it.Owner {
				if owner != nil {
					return nil
				}
				owner = &queueSource{Instance: instance, Project: session.Project, SessionKey: session.SessionKey}
			}
		}
	}
	return owner
}

func (c *queueCenter) cancelDependenciesLocked(cancelled *queueItem, note string, views map[string]queueView) error {
	prevByID := map[string]*queueItem{}
	if prev := c.items[cancelled.ID]; prev != nil {
		prevByID[cancelled.ID] = prev
	}
	changes, wakes := c.queueCancellationEffectsLocked([]*queueItem{cancelled}, nil, views)
	for _, ch := range changes {
		if _, ok := prevByID[ch.ID]; !ok {
			if prev := c.items[ch.ID]; prev != nil {
				prevByID[ch.ID] = prev
			}
		}
	}
	wakes = c.queueDAGEffectsLocked(prevByID, changes, wakes, views)
	return c.commitWakesLocked(note, changes, wakes)
}

func (c *queueCenter) queueCancellationEffectsLocked(changes []*queueItem, wakes []queuePendingWake, views map[string]queueView) ([]*queueItem, []queuePendingWake) {
	changed := make(map[string]*queueItem, len(changes))
	for _, it := range changes {
		changed[it.ID] = it
	}
	now := c.now()
	for _, cancelled := range changes {
		if cancelled.Status != queueStatusCancelled {
			continue
		}
		for _, it := range c.items {
			inWaits := slices.Contains(it.WaitsOn.dependencies(), cancelled.ID)
			inLinear := slices.Contains(it.LinearOrder, cancelled.ID)
			if !inWaits && !inLinear {
				continue
			}
			next := changed[it.ID]
			if next == nil {
				next = it
			}
			allowWaits := inWaits && (next.Status == queueStatusQueued || next.Status == queueStatusRunning)
			allowLinear := inLinear && (next.Status == queueStatusQueued || next.Status == queueStatusRunning ||
				(next.Status == queueStatusDone && next.Stage != "" && next.Stage != queueStageMerged &&
					!(next.Result == queueResultBlocked && next.ResolvedBy != "")))
			if !allowWaits && !allowLinear {
				continue
			}
			if next == it {
				next = it.clone()
				changed[it.ID] = next
				changes = append(changes, next)
			}
			if allowWaits {
				next.LastError = "依赖 " + cancelled.ID + " 已取消"
				next.note(now, next.Status, next.LastError)
				source := queueDependencyOwner(next, views)
				wakes = append(wakes, c.prepareWakeLocked(next, source, ":dependency-cancelled:"+cancelled.ID, wakes))
			}
			if allowLinear {
				msg := "线性前置 " + cancelled.ID + " 已取消"
				next.note(now, next.Status, msg)
				source := queueDependencyOwner(next, views)
				prompt := fmt.Sprintf("【LinearOrder 前置取消】%s（%s）已被取消，请核对下游 %s（%s）的 linear_order 与 Train 归属。\n详情：GET /v1/queue/items/%s",
					cancelled.ID, queueSummary(cancelled.Title), next.ID, queueSummary(next.Title), next.ID)
				wakes = append(wakes, c.prepareCustomWakeLocked(next, source, fmt.Sprintf("cb:%s:linear-order-cancelled:%s:r%d", next.ID, cancelled.ID, cancelled.Revision), prompt, wakes))
			}
		}
	}
	return changes, wakes
}
