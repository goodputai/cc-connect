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

const (
	queueBatchOrderLimit  = 8
	queueBatchOrderBytes  = 16 * 1024
	queueTurnReceiptLimit = queueLaneLimit + queueLaneReservedHigh + 1
)

type queueBrief struct {
	ID         string `json:"id"`
	Revision   uint64 `json:"revision"`
	Source     string `json:"source"`
	Line       string `json:"line"`
	Batch      string `json:"batch"`
	Summary    string `json:"summary"`
	Appends    int    `json:"appends"`
	NewSession bool   `json:"new_session,omitempty"`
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

func (it *queueItem) dispatchLabel(kind string) string {
	label := kind + " " + it.ID
	var scope []string
	if it.Line != "" {
		scope = append(scope, "工作线 "+it.Line)
	}
	if batch := it.batchName(); batch != "" {
		scope = append(scope, "批次 "+batch)
	}
	if len(scope) != 0 {
		label += "（" + strings.Join(scope, "｜") + "）"
	}
	return label
}

func (record queueSteerRecord) isDispatchAppend() bool {
	// A direct, unacknowledged steer has no numbered receipt. Replaying it
	// as a durable append in a continuation or sibling could execute it twice.
	return !(record.Number == 0 && record.State == queueSteerPending) &&
		record.Kind != queueAppendTakeover && record.State != queueSteerRejected
}

func (it *queueItem) hasActiveSteers() bool {
	return slices.ContainsFunc(it.Steers, queueSteerRecord.isDispatchAppend)
}

func (it *queueItem) writeDispatchAppends(text *strings.Builder) {
	for index, record := range it.Steers {
		if !record.isDispatchAppend() {
			continue
		}
		if record.Number == 0 {
			record.Number, record.Kind = index+1, queueAppendSupplement
		}
		fmt.Fprintf(text, "\n\n%s", formatQueueAppend(record, false))
	}
}

func (c *queueCenter) prepareDispatchLocked(it *queueItem) {
	it.DispatchQueue = nil
	it.DispatchAppendThrough = 0
	it.DispatchBody = ""
	it.CoalescedCompletions = nil
	var text, coalesced strings.Builder
	var lane []*queueItem
	var coalescedIDs map[string]bool
	if !c.disableQueueBrief {
		lane = c.laneOrderLocked(it.lane())
		coalescedIDs = c.prepareCoalescedLocked(it, lane, &coalesced)
	}
	text.WriteString(it.Prompt)
	if it.Kind == queueKindOrder {
		c.prepareOrderDispatchLocked(it, lane, coalescedIDs, &text)
	}
	text.WriteString(coalesced.String())
	if !c.disableQueueBrief && it.BoardSnapshot != "" {
		c.writeBoardSnapshotLocked(it, &text)
	}
	if text.Len() > len(it.Prompt) {
		it.DispatchBody = text.String()
	}
}

func (c *queueCenter) prepareOrderDispatchLocked(it *queueItem, lane []*queueItem, coalescedIDs map[string]bool, text *strings.Builder) {
	if it.AppendRetryFor > 0 {
		fmt.Fprintf(text, "\n\n这是同一令的续轮。当前已确认读过第 %d 条追加，从现场继续处理未确认的追加，避免重做已经完成的操作。", it.ReadThrough)
	}
	if it.AppendRetryFor > 0 && it.Reason != "" {
		fmt.Fprintf(text, "\n\n上轮结项建议待复核：%s", it.Reason)
	}
	if !c.disableAppend {
		it.writeDispatchAppends(text)
		it.DispatchAppendThrough = it.appendCount()
	}

	var bodies strings.Builder
	included := 0
	for _, pending := range lane {
		if pending.ID == it.ID || pending.Kind != queueKindOrder || coalescedIDs[pending.ID] {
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
		count := pending.appendCount()
		it.DispatchQueue = append(it.DispatchQueue, queueBrief{
			ID: pending.ID, Revision: pending.Revision, Source: source,
			Line: pending.Line, Batch: pending.batchName(), Summary: queueSummary(summary),
			Appends: count, NewSession: pending.NewSession,
		})
		if included == queueBatchOrderLimit || pending.NewSession || !c.queueItemDispatchableLocked(pending) ||
			bodies.Len()+len(pending.Prompt) > queueBatchOrderBytes-256 {
			continue
		}
		var entry strings.Builder
		fmt.Fprintf(&entry, "\n\n%s｜追加 %d 条\n%s", pending.dispatchLabel("待办令"), count, pending.Prompt)
		pending.writeDispatchAppends(&entry)
		if bodies.Len()+entry.Len() <= queueBatchOrderBytes-256 {
			bodies.WriteString(entry.String())
			included++
		}
	}
	if len(it.DispatchQueue) == 0 {
		if it.DispatchAppendThrough != 0 {
			fmt.Fprintf(text, "\n\n完成时用独立一行 【队列处理】{\"read_through\":%d} 回报确已阅读的最新追加序号。", it.DispatchAppendThrough)
		}
		return
	}
	brief, _ := json.Marshal(it.DispatchQueue)
	fmt.Fprintf(text, "\n\n【本会话全部待办｜当前令 %s｜工作线 %s｜批次 %s】\n%s\n", it.ID, it.Line, it.batchName(), brief)
	text.WriteString("同泳道待办可跨工作线、跨批次一并办理，要求开新会话的令除外。可通过 GET /v1/queue/items/{id} 查看未内联的原令与追加。\n" +
		"请在最终回复用独立一行逐条回报本轮实际完成的令号、完成证据及已读追加序号。未处理的待办请勿写入 items，它们会留在队列。\n" +
		"仅同工作线内较新的令可取代旧令，使用 action=superseded 并填写 superseded_by 和 reason。")
	fmt.Fprintf(text, "\n【队列处理】{\"read_through\":%d,\"items\":[{\"id\":\"实际令号\",\"action\":\"done\",\"reason\":\"完成证据\",\"read_through\":0}]}",
		it.DispatchAppendThrough)
	if included > 0 {
		fmt.Fprintf(text, "\n\n【本会话可顺手合并处理的待办正文｜共 %d 条】%s", included, bodies.String())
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
		if json.Unmarshal([]byte(wire), &receipt) != nil || len(receipt.Items) > queueTurnReceiptLimit ||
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
	prevByID := make(map[string]*queueItem, len(changes))
	for _, ch := range changes {
		if prev := c.items[ch.ID]; prev != nil {
			prevByID[ch.ID] = prev
		}
	}
	changes, wakes = c.queueCancellationEffectsLocked(changes, wakes, views)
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

func (c *queueCenter) finishQueueTurnLocked(it *queueItem, body queueTurnReport, late bool, views map[string]queueView) error {
	receipt := body.QueueReceipt
	stepLimited := body.Reason == queueReasonToolStepLimit
	if stepLimited {
		// A guard notice reports a terminal interruption, with no claim
		// that appended or co-dispatched work was processed.
		receipt = nil
	}
	readThrough := it.ReadThrough
	if receipt != nil && !receipt.Invalid && receipt.ReadThrough <= it.appendOfferedThrough(false) {
		readThrough = max(readThrough, receipt.ReadThrough)
	}
	if !stepLimited && !c.disableAppend && it.appendCount() > readThrough {
		next := it.clone()
		next.ReadThrough = readThrough
		return c.continueAfterAppendLocked(next, body, views)
	}

	prefix, suffix := "", ""
	if late {
		prefix, suffix = "迟到的完成报告（先前误判 "+it.LastError+"）：", ":late"
	}
	next := c.doneItem(it, body, prefix)
	if late && next.Status == queueStatusDone && next.Executor == nil {
		next.assign(&queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey})
	}
	next.ReadThrough = readThrough
	if stepLimited && it.appendCount() > readThrough {
		// Keep the original order and its append journal available for
		// explicit append or reassignment. Keep dependents blocked.
		// Verify the center's hold behavior before enabling executor guards.
		// Disable guards and drain their reports before rolling back the center.
		if next.Executor == nil && it.Executor != nil {
			next.assign(it.Executor)
		}
		next.Status, next.Result, next.FinishedAt = queueStatusQueued, "", nil
		next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt = nil, nil, nil
		next.RetryHeld = true
		next.LastError = fmt.Sprintf("超步数中止，追加已读 %d/%d，待改派", readThrough, it.appendCount())
		next.note(c.now(), next.Status, next.LastError)
		return c.finishWakeWithViewsLocked(next, queueReasonToolStepLimit, suffix, true, views)
	}
	next.note(c.now(), next.Status, next.Result)
	force := late || strings.TrimSpace(body.Reason) != ""
	if receipt == nil || c.disableQueueBrief || it.Kind != queueKindOrder {
		return c.finishWakeWithViewsLocked(next, "finished", suffix, force, views)
	}

	changes, err := c.applyQueueReceiptLocked(it, next, *receipt)
	if err != nil {
		next = c.doneItem(it, body, prefix)
		if late && next.Status == queueStatusDone && next.Executor == nil {
			next.assign(&queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey})
		}
		next.ReadThrough = readThrough
		next.note(c.now(), next.Status, "queue receipt rejected: "+err.Error())
		return c.finishWakeWithViewsLocked(next, "queue receipt rejected", suffix, force, views)
	}
	if len(receipt.Items) == 0 {
		return c.finishWakeWithViewsLocked(next, "finished", suffix, force, views)
	}
	var wakes []queuePendingWake
	for _, item := range changes {
		// A receipt for a sibling alone does not opt the primary order
		// into a wake. Explicit outcomes, blocked replies, and DAG gate
		// reverts still notify their own sources.
		soloGateReverted := item.Stage != "" && item.Status == queueStatusQueued && strings.HasPrefix(item.Reason, "solo_verified gate:")
		blockedOrHeld := item.Result == queueResultBlocked || (item.Status == queueStatusQueued && item.LastError != "")
		if item.ID == it.ID && !force && !item.WakeSourceOnFinish && !soloGateReverted && !blockedOrHeld &&
			!slices.ContainsFunc(receipt.Items, func(action queueTurnAction) bool { return action.ID == it.ID }) {
			continue
		}
		wakeSuffix := ":receipt:" + it.ID + ":" + it.Attempt
		if item.ID == it.ID && soloGateReverted {
			wakeSuffix = fmt.Sprintf(":solo_gate:%d", item.Revision)
		}
		wakes = append(wakes, c.prepareWakeLocked(item, item.Source, wakeSuffix, wakes))
	}
	changes, wakes = c.queueCancellationEffectsLocked(changes, wakes, views)
	changes = c.finishCoalescedLocked(next, changes)
	prevByID := make(map[string]*queueItem, len(changes))
	for _, ch := range changes {
		if prev := c.items[ch.ID]; prev != nil {
			prevByID[ch.ID] = prev
		}
	}
	wakes = c.queueDAGEffectsLocked(prevByID, changes, wakes, views)
	return c.commitWakesLocked("queue receipt applied", changes, wakes)
}

func (c *queueCenter) applyQueueReceiptLocked(active, next *queueItem, receipt queueTurnReceipt) ([]*queueItem, error) {
	if receipt.Invalid || receipt.ReadThrough < 0 || receipt.ReadThrough > active.appendOfferedThrough(false) ||
		len(receipt.Items) > queueTurnReceiptLimit {
		return nil, errors.New("invalid queue receipt")
	}
	if len(receipt.Items) != 0 && (next.Result == queueResultBlocked || strings.HasPrefix(next.LastError, "【阻塞】")) {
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
			item.Status != queueStatusQueued || item.RetryHeld || item.lane() != active.lane() {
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
			return nil, fmt.Errorf("order %q is unavailable in the offered lane, repeated, or missing a reason", outcome.ID)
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
			if target.Stage != "" {
				probe := target.clone()
				probe.Status, probe.Result = queueStatusDone, queueResultDelivered
				if err := probe.validateStageEvidence(); err != nil {
					return nil, fmt.Errorf("order %q cannot be marked done: %w", target.ID, err)
				}
			}
			if target.ID != active.ID && (target.NewSession || outcome.ReadThrough != target.appendCount()) {
				return nil, fmt.Errorf("order %q needs to run in this session and confirm its appends", target.ID)
			}
			if target.ID != active.ID {
				done := c.doneItem(target, queueTurnReport{Tail: reason}, "")
				*changed = *done
				changed.ReadThrough = outcome.ReadThrough
				changed.note(c.now(), changed.Status, "completed with "+active.ID+": "+reason)
			}
		case "superseded":
			replacement := available(outcome.By)
			if replacement == nil || target.Line == "" || replacement.Line != target.Line || replacement.Seq <= target.Seq ||
				slices.Contains(replacement.WaitsOn.dependencies(), target.ID) ||
				slices.Contains(replacement.LinearOrder, target.ID) {
				return nil, fmt.Errorf("order %q needs a later order from the same line", target.ID)
			}
			// If doneItem cleared Executor on a pre-solo_verified DAG gate revert,
			// restore it before superseding so POST /restore remains functional.
			if target.ID == active.ID && changed.Executor == nil {
				if active.Executor != nil {
					cp := *active.Executor
					changed.Executor = &cp
				} else {
					recovered := &queueSource{Instance: active.Instance, Project: active.Project, SessionKey: active.SessionKey}
					if queueTargetValid(recovered) {
						changed.Executor = recovered
					}
				}
			}
			c.markSuperseded(changed, replacement.ID, reason)
			if err := c.validateStageOrderLocked(changed); err != nil {
				return nil, fmt.Errorf("order %q cannot be superseded: %w", target.ID, err)
			}
		default:
			return nil, fmt.Errorf("unsupported outcome %q for %s", outcome.Action, outcome.ID)
		}
	}
	return changes, nil
}
