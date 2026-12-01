package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var queueBatchHeader = regexp.MustCompile(`^【批次\s*([A-Za-z0-9][A-Za-z0-9_.-]{0,79})\s*[｜|】]`)

type queueBrief struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
	Source   string `json:"source"`
	Line     string `json:"line"`
	Batch    string `json:"batch"`
	Summary  string `json:"summary"`
	Appends  int    `json:"appends"`
}

type queueTurnReceipt struct {
	ReadThrough int               `json:"read_through"`
	Items       []queueTurnAction `json:"items,omitempty"`
	Invalid     bool              `json:"invalid,omitempty"`
}

type queueTurnAction struct {
	ID          string `json:"id"`
	Action      string `json:"action"`
	By          string `json:"superseded_by,omitempty"`
	Reason      string `json:"reason"`
	ReadThrough int    `json:"read_through,omitempty"`
}

func queuePromptBatch(prompt string) string {
	first, _, _ := strings.Cut(strings.TrimSpace(prompt), "\n")
	if match := queueBatchHeader.FindStringSubmatch(first); match != nil {
		return match[1]
	}
	return ""
}

func (it *queueItem) batchName() string {
	if it.Batch != "" {
		return it.Batch
	}
	return queuePromptBatch(it.Prompt)
}

func queueSummary(text string) string {
	runes := []rune(strings.Join(strings.Fields(text), " "))
	if len(runes) > 120 {
		return string(runes[:119]) + "…"
	}
	return string(runes)
}

func (c *queueCenter) prepareDispatchLocked(it *queueItem) {
	it.DispatchQueue = nil
	it.DispatchAppendThrough = 0
	it.DispatchBody = ""
	it.CoalescedCompletions = nil
	var text strings.Builder
	text.WriteString(it.Prompt)
	if it.Kind == queueKindOrder {
		c.prepareOrderDispatchLocked(it, &text)
	}
	if !c.disableQueueBrief {
		c.prepareCoalescedLocked(it, &text)
		if it.BoardSnapshot != "" {
			c.writeBoardSnapshotLocked(it, &text)
		}
	}
	if text.Len() > len(it.Prompt) {
		it.DispatchBody = text.String()
	}
}

func (c *queueCenter) prepareOrderDispatchLocked(it *queueItem, text *strings.Builder) {
	if it.AppendRetryFor > 0 {
		fmt.Fprintf(text, "\n\n这是同一令的续轮。当前已确认读过第 %d 条追加，从现场继续处理未确认的追加，避免重做已经完成的操作。", it.ReadThrough)
	}
	if it.AppendRetryFor > 0 && it.Reason != "" {
		fmt.Fprintf(text, "\n\n上轮结项建议待复核：%s", it.Reason)
	}
	if !c.disableAppend {
		for index, record := range it.Steers {
			if record.Kind == queueAppendTakeover || record.State == queueSteerRejected {
				continue
			}
			if record.Number == 0 {
				record.Number, record.Kind = index+1, queueAppendSupplement
			}
			fmt.Fprintf(text, "\n\n%s", formatQueueAppend(record, false))
		}
		if count := it.appendCount(); count != 0 {
			it.DispatchAppendThrough = count
			fmt.Fprintf(text, "\n\n完成时用独立一行 【队列处理】{\"read_through\":%d} 回报确已阅读的最新追加序号。", count)
		}
	}
	if !c.disableQueueBrief {
		for _, pending := range c.laneOrderLocked(it.lane()) {
			if pending.ID == it.ID || pending.Kind != queueKindOrder {
				continue
			}
			source := pending.SourceRef
			if source == "" {
				source = pending.RegisteredBy
			}
			if queueTargetValid(pending.Source) {
				source = pending.Source.Project + "/" + pending.Source.SessionKey
			}
			summary := pending.Title
			if summary == "" {
				summary = pending.Prompt
			}
			it.DispatchQueue = append(it.DispatchQueue, queueBrief{
				ID: pending.ID, Revision: pending.Revision, Source: source,
				Line: pending.Line, Batch: pending.batchName(), Summary: queueSummary(summary),
				Appends: pending.appendCount(),
			})
		}
	}
	if len(it.DispatchQueue) != 0 {
		brief, _ := json.Marshal(it.DispatchQueue)
		fmt.Fprintf(text, "\n\n【本会话全部待办｜当前令 %s｜工作线 %s｜批次 %s】\n%s\n", it.ID, it.Line, it.batchName(), brief)
		text.WriteString("待办摘要仅供核对。可通过 GET /v1/queue/items/{id} 查看原令与追加。同线同批才能合并。同线较新的令可以取代旧令，必须说明依据。其余待办留在队列。\n" +
			"在最终回复用独立一行 【队列处理】{\"read_through\":0,\"items\":[{\"id\":\"实际令号\",\"action\":\"done\",\"reason\":\"完成证据\",\"read_through\":0}]} 逐条回报实际处理。判取代用 action=superseded，另填 superseded_by 和 reason。")
	}
}

func parseQueueReceipt(content string) *queueTurnReceipt {
	var parsed *queueTurnReceipt
	for line := range strings.SplitSeq(content, "\n") {
		wire, found := strings.CutPrefix(strings.TrimSpace(line), "【队列处理】")
		if !found {
			continue
		}
		if parsed != nil {
			return &queueTurnReceipt{Invalid: true}
		}
		var receipt queueTurnReceipt
		if json.Unmarshal([]byte(wire), &receipt) != nil || len(receipt.Items) > queueLaneLimit+1 ||
			receipt.ReadThrough < 0 || !strings.HasPrefix(strings.TrimSpace(wire), "{") {
			return &queueTurnReceipt{Invalid: true}
		}
		parsed = &receipt
	}
	return parsed
}

// A done report racing a durable append cannot finish the order until the
// executor has acknowledged the append. The retry retains idempotency and lane.
func (c *queueCenter) continueAfterAppendLocked(it *queueItem, body queueTurnReport, views map[string]queueView) error {
	next := it.clone()
	if next.Executor == nil {
		next.assign(&queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey})
	}
	next.Status, next.DispatchedAt, next.FinishedAt = queueStatusQueued, nil, nil
	next.CoalescedCompletions = nil
	next.RestartPending, next.CheckRestart = false, false
	next.Tail, next.ReplyMessageID = finalReplyTail(body.Tail), body.ReplyMessageID
	next.clearStall()
	required := it.appendCount()
	held := it.AppendRetryFor == required
	wakeSource := held
	next.LastError, next.AppendRetryFor = "", required
	if held {
		next.RetryHeld = true
		next.LastError = fmt.Sprintf("续轮后仍未确认已读第 %d 条追加，等待人工处理", required)
	}
	note := fmt.Sprintf("continue to read append #%d", required)
	next.note(c.now(), next.Status, note)
	changes := []*queueItem{next}
	var wakes []queuePendingWake
	if receipt := body.QueueReceipt; receipt != nil && len(receipt.Items) != 0 && !c.disableQueueBrief {
		r := *receipt
		r.ReadThrough = it.ReadThrough
		resolved, err := c.applyQueueReceiptLocked(it, c.doneItem(it, body, ""), r)
		if err != nil {
			next.Reason = err.Error()
			next.note(c.now(), next.Status, "queue receipt rejected: "+err.Error())
		} else {
			// The current order needs the unread append. Independently
			// confirmed sibling outcomes are still settled once, now.
			if current := resolved[0]; current.SupersededBy != "" {
				next.Reason = "上轮建议由 " + current.SupersededBy + " 取代：" + current.Reason
				wakeSource = true
			}
			changes = append(changes, resolved[1:]...)
			for _, sibling := range resolved[1:] {
				wakes = append(wakes, c.prepareWakeLocked(sibling, sibling.Source, ":receipt:"+it.ID+":"+it.Attempt, wakes))
			}
		}
	}
	if wakeSource {
		wakes = append(wakes, c.prepareWakeLocked(next, next.Source, ":append:"+it.Attempt, wakes))
	}
	changes, wakes = c.queueCancellationEffectsLocked(changes, wakes, views)
	return c.commitWakesLocked(note, changes, wakes)
}

func (c *queueCenter) finishQueueTurnLocked(it *queueItem, body queueTurnReport, late bool, views map[string]queueView) error {
	receipt := body.QueueReceipt
	readThrough := it.ReadThrough
	if receipt != nil && !receipt.Invalid && receipt.ReadThrough <= it.appendOfferedThrough(false) {
		readThrough = max(readThrough, receipt.ReadThrough)
	}
	if !c.disableAppend && it.appendCount() > readThrough {
		next := it.clone()
		next.ReadThrough = readThrough
		return c.continueAfterAppendLocked(next, body, views)
	}

	prefix, suffix := "", ""
	if late {
		prefix, suffix = "迟到的完成报告（先前误判 "+it.LastError+"）：", ":late"
	}
	next := c.doneItem(it, body, prefix)
	if late && next.Executor == nil {
		next.assign(&queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey})
	}
	next.ReadThrough = readThrough
	next.note(c.now(), next.Status, next.Result)
	force := late || strings.TrimSpace(body.Reason) != ""
	if receipt == nil || c.disableQueueBrief || it.Kind != queueKindOrder {
		return c.finishWakeLocked(next, "finished", suffix, force)
	}

	changes, err := c.applyQueueReceiptLocked(it, next, *receipt)
	if err != nil {
		next = c.doneItem(it, body, prefix)
		if late && next.Executor == nil {
			next.assign(&queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey})
		}
		next.ReadThrough = readThrough
		next.note(c.now(), next.Status, "queue receipt rejected: "+err.Error())
		return c.finishWakeLocked(next, "queue receipt rejected", suffix, force)
	}
	if len(receipt.Items) == 0 {
		return c.finishWakeLocked(next, "finished", suffix, force)
	}
	var wakes []queuePendingWake
	for _, item := range changes {
		wakes = append(wakes, c.prepareWakeLocked(item, item.Source, ":receipt:"+it.ID+":"+it.Attempt, wakes))
	}
	changes, wakes = c.queueCancellationEffectsLocked(changes, wakes, views)
	changes = c.finishCoalescedLocked(next, changes)
	return c.commitWakesLocked("queue receipt applied", changes, wakes)
}

func (c *queueCenter) applyQueueReceiptLocked(active, next *queueItem, receipt queueTurnReceipt) ([]*queueItem, error) {
	if receipt.Invalid || receipt.ReadThrough < 0 || receipt.ReadThrough > active.appendOfferedThrough(false) ||
		len(receipt.Items) > queueLaneLimit+1 {
		return nil, errors.New("invalid queue receipt")
	}
	if len(receipt.Items) != 0 && next.Result == queueResultBlocked {
		return nil, errors.New("blocked reply cannot close other orders")
	}
	offered := map[string]uint64{}
	for _, brief := range active.DispatchQueue {
		offered[brief.ID] = brief.Revision
	}
	available := func(id string) *queueItem {
		if id == active.ID {
			return active
		}
		item := c.items[id]
		if revision, ok := offered[id]; !ok || item == nil || item.Revision != revision ||
			item.Status != queueStatusQueued || item.RetryHeld || item.lane() != active.lane() ||
			item.Line == "" || item.Line != active.Line {
			return nil
		}
		return item
	}

	changes := []*queueItem{next}
	seen := map[string]bool{}
	for _, outcome := range receipt.Items {
		target := available(outcome.ID)
		reason := strings.TrimSpace(outcome.Reason)
		if target == nil || seen[outcome.ID] || reason == "" {
			return nil, fmt.Errorf("order %q is unavailable, outside the line, repeated, or missing a reason", outcome.ID)
		}
		seen[outcome.ID] = true
		changed := next
		if target.ID != active.ID {
			changed = target.clone()
			changes = append(changes, changed)
		}
		switch outcome.Action {
		case "done":
			if outcome.By != "" || !c.dependenciesDoneLocked(target.WaitsOn) {
				return nil, fmt.Errorf("order %q is not eligible for done", target.ID)
			}
			if target.ID != active.ID && (active.batchName() == "" || active.batchName() != target.batchName() ||
				outcome.ReadThrough != target.appendCount()) {
				return nil, fmt.Errorf("order %q must be in the same batch, eligible, and confirm its appends", target.ID)
			}
			if target.ID != active.ID {
				done := c.doneItem(target, queueTurnReport{Tail: reason}, "")
				*changed = *done
				changed.ReadThrough = outcome.ReadThrough
				changed.note(c.now(), changed.Status, "completed with "+active.ID+": "+reason)
			}
		case "superseded":
			replacement := available(outcome.By)
			if replacement == nil || replacement.Seq <= target.Seq ||
				slices.Contains(replacement.WaitsOn.dependencies(), target.ID) {
				return nil, fmt.Errorf("order %q needs a later order from the same line", target.ID)
			}
			c.markSuperseded(changed, replacement.ID, reason)
		default:
			return nil, fmt.Errorf("unsupported outcome %q for %s", outcome.Action, outcome.ID)
		}
	}
	return changes, nil
}
