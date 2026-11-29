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
	changes := []*queueItem{cancelled}
	var wakes []queuePendingWake
	now := c.now()
	for _, it := range c.items {
		if (it.Status != queueStatusQueued && it.Status != queueStatusRunning) ||
			!slices.Contains(it.WaitsOn.dependencies(), cancelled.ID) {
			continue
		}
		next := it.clone()
		next.LastError = "依赖 " + cancelled.ID + " 已取消"
		next.note(now, next.Status, next.LastError)
		changes = append(changes, next)
		source := queueDependencyOwner(next, views)
		wakes = append(wakes, c.prepareWakeLocked(next, source, ":dependency-cancelled:"+cancelled.ID, wakes))
	}
	return c.commitWakesLocked(note, changes, wakes)
}
