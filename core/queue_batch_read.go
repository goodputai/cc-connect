package core

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	queueCoalesceLimit  = 12
	queueCoalesceBytes  = 24 * 1024
	queueSnapshotLimit  = 40
	queueSnapshotBytes  = 8 * 1024
	queueSnapshotRecent = 35 * time.Minute
)

type queueCompletionRef struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
}

func (c *queueCenter) prepareCoalescedLocked(it *queueItem, text *strings.Builder) {
	var body strings.Builder
	for _, pending := range c.laneOrderLocked(it.lane()) {
		if pending.ID == it.ID || pending.Kind != queueKindCompletion || !c.queueItemDispatchableLocked(pending) {
			continue
		}
		// Reserve space for the section heading and preserve a prefix of the
		// lane. A large next receipt can still dispatch on its own turn.
		entry := fmt.Sprintf("\n\n回执 %s\n%s", pending.ID, pending.Prompt)
		if len(it.CoalescedCompletions) == queueCoalesceLimit || body.Len()+len(entry) > queueCoalesceBytes-256 {
			break
		}
		body.WriteString(entry)
		it.CoalescedCompletions = append(it.CoalescedCompletions, queueCompletionRef{pending.ID, pending.Revision})
	}
	if len(it.CoalescedCompletions) != 0 {
		fmt.Fprintf(text, "\n\n【本会话积压回执批量合并｜共 %d 条】\n请在本轮一并阅读处理以下回执。%s", len(it.CoalescedCompletions), body.String())
	}
}

// Append read receipts to the same WAL transaction as the primary result.
// The dispatched revision is the proof of which exact text the agent saw.
func (c *queueCenter) finishCoalescedLocked(it *queueItem, changes []*queueItem) []*queueItem {
	offered := it.CoalescedCompletions
	it.CoalescedCompletions = nil
	if it.Status != queueStatusDone || it.Result != queueResultDelivered {
		return changes
	}
	for _, ref := range offered {
		current := c.items[ref.ID]
		if current == nil || current.ID == it.ID || current.Kind != queueKindCompletion ||
			current.Status != queueStatusQueued || current.Revision != ref.Revision || current.lane() != it.lane() {
			continue
		}
		next := current.clone()
		next.clearCompletionPreempt()
		next.Status, next.Result, next.FinishedAt = queueStatusDone, queueResultDelivered, it.FinishedAt
		next.LastError, next.Reason = "", ""
		next.note(*it.FinishedAt, next.Status, "coalesced with "+it.ID)
		changes = append(changes, next)
	}
	return changes
}

type queueSnapshotRow struct {
	ID             string `json:"id"`
	State          string `json:"state"`
	Line           string `json:"line,omitempty"`
	Batch          string `json:"batch,omitempty"`
	Due            string `json:"due,omitempty"`
	Overdue        *bool  `json:"overdue,omitempty"`
	Owner          string `json:"owner,omitempty"`
	Executor       string `json:"executor,omitempty"`
	RunningSeconds *int64 `json:"running_seconds,omitempty"`
	Appends        *int   `json:"appends,omitempty"`
	Result         string `json:"result,omitempty"`
	Finished       string `json:"finished_at,omitempty"`
	Tail           string `json:"tail,omitempty"`
}

func snapshotQueueRow(it *queueItem, now time.Time, overdue bool) queueSnapshotRow {
	row := queueSnapshotRow{ID: it.ID, State: it.Status, Line: queueSummary(it.Line), Batch: queueSummary(it.batchName())}
	if it.Status == queueStatusDone || it.Status == queueStatusCancelled {
		row.Result, row.Finished, row.Tail = it.Result, it.FinishedAt.Format(time.RFC3339), queueSummary(it.Tail)
		return row
	}
	seconds, appends := int64(0), it.appendCount()
	if it.Status == queueStatusRunning {
		for _, started := range []*time.Time{it.ExecutionStartedAt, it.StartedAt, it.DispatchedAt} {
			if started != nil {
				seconds = max(0, int64(now.Sub(*started)/time.Second))
				break
			}
		}
	}
	row.Due, row.Owner = it.Due, queueSummary(it.Owner)
	row.Overdue, row.RunningSeconds, row.Appends = &overdue, &seconds, &appends
	if it.Executor != nil {
		row.Executor = queueSummary(it.Instance + "/" + it.Project + "/" + it.SessionKey)
	}
	return row
}

func (c *queueCenter) writeBoardSnapshotLocked(dispatch *queueItem, text *strings.Builder) {
	now := c.now()
	var open, recent []*queueItem
	overdue := make(map[string]bool)
	for _, item := range c.items {
		if item.Board != dispatch.BoardSnapshot {
			continue
		}
		if item.ID == dispatch.ID {
			item = dispatch
		}
		switch item.Status {
		case queueStatusRunning, queueStatusQueued:
			open = append(open, item)
			due, _ := ParseQueueDue(item.Due)
			if !due.IsZero() && due.Before(now) {
				overdue[item.ID] = true
			}
		case queueStatusDone, queueStatusCancelled:
			if item.FinishedAt != nil && !item.FinishedAt.Before(now.Add(-queueSnapshotRecent)) && !item.FinishedAt.After(now) {
				recent = append(recent, item)
			}
		}
	}
	sort.Slice(open, func(i, j int) bool {
		if open[i].Status != open[j].Status {
			return open[i].Status == queueStatusRunning
		}
		if left, right := overdue[open[i].ID], overdue[open[j].ID]; left != right {
			return left
		}
		if open[i].Priority != open[j].Priority {
			return open[i].Priority < open[j].Priority
		}
		return open[i].Seq < open[j].Seq
	})
	sort.Slice(recent, func(i, j int) bool {
		if recent[i].FinishedAt.Equal(*recent[j].FinishedAt) {
			return recent[i].Seq > recent[j].Seq
		}
		return recent[i].FinishedAt.After(*recent[j].FinishedAt)
	})
	var body strings.Builder
	shown := 0
	for _, item := range append(open, recent...) {
		row, _ := json.Marshal(snapshotQueueRow(item, now, overdue[item.ID]))
		if shown == queueSnapshotLimit || body.Len()+len(row)+1 > queueSnapshotBytes-256 {
			break
		}
		body.Write(row)
		body.WriteByte('\n')
		shown++
	}
	total := len(open) + len(recent)
	fmt.Fprintf(text, "\n\n【看板 %s 开工快照｜共 %d 条（开放 %d，近 35 分钟终态 %d）｜显示 %d】\n",
		dispatch.BoardSnapshot, total, len(open), len(recent), shown)
	text.WriteString(body.String())
	if shown < total {
		fmt.Fprintf(text, "已截断，另外 %d 条请查看队列看板。\n", total-shown)
	}
}
