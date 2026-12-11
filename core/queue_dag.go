package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	queueStageImpl         = "impl"
	queueStageReviewLoop   = "review_loop"
	queueStageSoloTest     = "solo_test"
	queueStageSoloVerified = "solo_verified"
	queueStageAligned      = "aligned"
	queueStageMerged       = "merged"
)

type queueSoloEvidence struct {
	BaseSHA    string     `json:"base_sha,omitempty"`
	HeadSHA    string     `json:"head_sha,omitempty"`
	ReviewURL  string     `json:"review_url,omitempty"`
	PPURunID   string     `json:"ppu_run_id,omitempty"`
	PPUCluster string     `json:"ppu_cluster,omitempty"`
	VerifiedAt *time.Time `json:"verified_at,omitempty"`
}

func (e *queueSoloEvidence) clone() *queueSoloEvidence {
	if e == nil {
		return nil
	}
	cp := *e
	if e.VerifiedAt != nil {
		t := *e.VerifiedAt
		cp.VerifiedAt = &t
	}
	return &cp
}

func (e *queueSoloEvidence) normalize() *queueSoloEvidence {
	if e == nil {
		return nil
	}
	cp := e.clone()
	cp.BaseSHA = strings.TrimSpace(cp.BaseSHA)
	cp.HeadSHA = strings.TrimSpace(cp.HeadSHA)
	cp.ReviewURL = strings.TrimSpace(cp.ReviewURL)
	cp.PPURunID = strings.TrimSpace(cp.PPURunID)
	cp.PPUCluster = strings.TrimSpace(cp.PPUCluster)
	if cp.BaseSHA == "" && cp.HeadSHA == "" && cp.ReviewURL == "" &&
		cp.PPURunID == "" && cp.PPUCluster == "" && cp.VerifiedAt == nil {
		return nil
	}
	return cp
}

func mergeSoloEvidence(existing, patch *queueSoloEvidence, explicitNull bool) *queueSoloEvidence {
	if explicitNull {
		return nil
	}
	if patch == nil {
		return existing.clone()
	}
	if existing == nil {
		return patch.normalize()
	}
	cp := existing.clone()
	if patch.BaseSHA != "" {
		cp.BaseSHA = patch.BaseSHA
	}
	if patch.HeadSHA != "" {
		cp.HeadSHA = patch.HeadSHA
	}
	if patch.ReviewURL != "" {
		cp.ReviewURL = patch.ReviewURL
	}
	if patch.PPURunID != "" {
		cp.PPURunID = patch.PPURunID
	}
	if patch.PPUCluster != "" {
		cp.PPUCluster = patch.PPUCluster
	}
	if patch.VerifiedAt != nil {
		t := *patch.VerifiedAt
		cp.VerifiedAt = &t
	}
	return cp.normalize()
}

func mergeRepoRef(existing, patch *queueRepoRef, explicitNull bool) *queueRepoRef {
	if explicitNull {
		return nil
	}
	if patch == nil {
		return existing.clone()
	}
	if existing == nil {
		return patch.normalize()
	}
	cp := existing.clone()
	if patch.Repo != "" {
		cp.Repo = patch.Repo
	}
	if patch.PRNumber > 0 {
		cp.PRNumber = patch.PRNumber
	}
	if patch.PRURL != "" {
		cp.PRURL = patch.PRURL
	}
	if patch.BaseBranch != "" {
		cp.BaseBranch = patch.BaseBranch
	}
	if patch.HeadBranch != "" {
		cp.HeadBranch = patch.HeadBranch
	}
	if patch.BaseSHA != "" {
		cp.BaseSHA = patch.BaseSHA
	}
	if patch.HeadSHA != "" {
		cp.HeadSHA = patch.HeadSHA
	}
	return cp.normalize()
}

func (e *queueSoloEvidence) missingSlots(docOnly bool) []string {
	var missing []string
	if e == nil || e.BaseSHA == "" {
		missing = append(missing, "base_sha")
	}
	if e == nil || e.HeadSHA == "" {
		missing = append(missing, "head_sha")
	}
	if e == nil || e.ReviewURL == "" {
		missing = append(missing, "review_url")
	}
	if !docOnly && (e == nil || e.PPURunID == "") {
		missing = append(missing, "ppu_run_id")
	}
	return missing
}

type queueRepoRef struct {
	Repo       string `json:"repo,omitempty"`
	PRNumber   int    `json:"pr_number,omitempty"`
	PRURL      string `json:"pr_url,omitempty"`
	BaseBranch string `json:"base_branch,omitempty"`
	HeadBranch string `json:"head_branch,omitempty"`
	BaseSHA    string `json:"base_sha,omitempty"`
	HeadSHA    string `json:"head_sha,omitempty"`
}

func (r *queueRepoRef) clone() *queueRepoRef {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

func (r *queueRepoRef) normalize() *queueRepoRef {
	if r == nil {
		return nil
	}
	cp := r.clone()
	cp.Repo = strings.TrimSpace(cp.Repo)
	cp.PRURL = strings.TrimSpace(cp.PRURL)
	cp.BaseBranch = strings.TrimSpace(cp.BaseBranch)
	cp.HeadBranch = strings.TrimSpace(cp.HeadBranch)
	cp.BaseSHA = strings.TrimSpace(cp.BaseSHA)
	cp.HeadSHA = strings.TrimSpace(cp.HeadSHA)
	if cp.Repo == "" && cp.PRNumber == 0 && cp.PRURL == "" &&
		cp.BaseBranch == "" && cp.HeadBranch == "" && cp.BaseSHA == "" && cp.HeadSHA == "" {
		return nil
	}
	return cp
}

func validQueueStage(stage string) bool {
	switch stage {
	case "", queueStageImpl, queueStageReviewLoop, queueStageSoloTest,
		queueStageSoloVerified, queueStageAligned, queueStageMerged:
		return true
	}
	return false
}

func queueStageRank(stage string) int {
	switch stage {
	case queueStageImpl:
		return 1
	case queueStageReviewLoop:
		return 2
	case queueStageSoloTest:
		return 3
	case queueStageSoloVerified:
		return 4
	case queueStageAligned:
		return 5
	case queueStageMerged:
		return 6
	default:
		return 0
	}
}

func queueStageRequiresEvidence(stage string) bool {
	return queueStageRank(stage) >= queueStageRank(queueStageSoloVerified)
}

func normalizeQueueIDList(raw []string) []string {
	var ids []string
	seen := make(map[string]bool, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" || seen[entry] {
			continue
		}
		seen[entry] = true
		ids = append(ids, entry)
	}
	return ids
}

func (it *queueItem) validateStageEvidence() error {
	if !validQueueStage(it.Stage) {
		return fmt.Errorf("invalid stage %q: must be one of impl, review_loop, solo_test, solo_verified, aligned, merged", it.Stage)
	}
	if it.TrainID != "" && it.Stage == "" {
		return fmt.Errorf("train_id %q requires a DAG stage", it.TrainID)
	}
	if queueStageRequiresEvidence(it.Stage) {
		if missing := it.SoloEvidence.missingSlots(it.DocOnly); len(missing) > 0 {
			return fmt.Errorf("stage %q requires solo_evidence: missing %s", it.Stage, strings.Join(missing, ", "))
		}
	}
	if it.Stage != "" && it.Status == queueStatusDone && it.Result != queueResultBlocked && !queueStageRequiresEvidence(it.Stage) {
		return fmt.Errorf("cannot mark DAG item done before solo_verified (current stage: %q)", it.Stage)
	}
	return nil
}

func (c *queueCenter) linearPredSatisfiedForAlign(dep *queueItem) bool {
	if dep == nil || dep.Status == queueStatusCancelled || dep.Result == queueResultBlocked {
		return false
	}
	if dep.Stage != "" {
		return queueStageRank(dep.Stage) >= queueStageRank(queueStageAligned)
	}
	return dep.Status == queueStatusDone
}

func (c *queueCenter) linearPredSatisfiedForMerge(dep *queueItem) bool {
	if dep == nil || dep.Status == queueStatusCancelled || dep.Result == queueResultBlocked {
		return false
	}
	if dep.Stage != "" {
		return dep.Stage == queueStageMerged
	}
	return dep.Status == queueStatusDone
}

func (c *queueCenter) validateStageOrderLocked(it *queueItem) error {
	if it.Status != queueStatusCancelled && (it.Stage == queueStageAligned || it.Stage == queueStageMerged) {
		if it.Result == queueResultBlocked {
			return fmt.Errorf("stage %q cannot be entered while item is blocked", it.Stage)
		}
		if it.WaitsOn != nil && it.WaitsOn.Text != "" {
			return fmt.Errorf("stage %q requires waits_on text to be cleared first", it.Stage)
		}
		for _, depID := range it.WaitsOn.dependencies() {
			dep := c.items[depID]
			if dep == nil || dep.Status != queueStatusDone || dep.Result == queueResultBlocked {
				return fmt.Errorf("stage %q requires hard_dep %q to be done", it.Stage, depID)
			}
		}
		for _, depID := range it.LinearOrder {
			dep := c.items[depID]
			if it.Stage == queueStageAligned && !c.linearPredSatisfiedForAlign(dep) {
				return fmt.Errorf("stage %q requires linear_order predecessor %q to be aligned or merged", it.Stage, depID)
			}
			if it.Stage == queueStageMerged && !c.linearPredSatisfiedForMerge(dep) {
				return fmt.Errorf("stage %q requires linear_order predecessor %q to be merged", it.Stage, depID)
			}
		}
	}
	// Guard against regressing/reopening an item while downstream linear_order or
	// hard_dep (waits_on) dependents are already aligned or merged.
	if it.ID != "" {
		for _, down := range c.items {
			if down == nil || down.ID == it.ID || down.Status == queueStatusCancelled {
				continue
			}
			downRank := queueStageRank(down.Stage)
			if slices.Contains(down.LinearOrder, it.ID) {
				if downRank >= queueStageRank(queueStageMerged) && !c.linearPredSatisfiedForMerge(it) {
					return fmt.Errorf("cannot set stage %q while downstream linear_order item %q is %s", it.Stage, down.ID, down.Stage)
				}
				if downRank >= queueStageRank(queueStageAligned) && !c.linearPredSatisfiedForAlign(it) {
					return fmt.Errorf("cannot set stage %q while downstream linear_order item %q is %s; regress or eject downstream first", it.Stage, down.ID, down.Stage)
				}
			}
			if slices.Contains(down.WaitsOn.dependencies(), it.ID) &&
				downRank >= queueStageRank(queueStageAligned) &&
				(it.Status != queueStatusDone || it.Result == queueResultBlocked) {
				return fmt.Errorf("cannot reopen or mark %q non-done while downstream hard_dep item %q is %s; regress downstream first", it.ID, down.ID, down.Stage)
			}
		}
	}
	return nil
}

func (c *queueCenter) validateLinearOrderLocked(id string, waits *queueWaits, linearOrder []string) error {
	if len(linearOrder) == 0 {
		return nil
	}
	hardDeps := make(map[string]bool)
	if waits != nil {
		for _, dep := range waits.dependencies() {
			hardDeps[dep] = true
		}
	}
	for _, dep := range linearOrder {
		if dep == id && id != "" {
			return errorsNew("item cannot have linear_order on itself")
		}
		if hardDeps[dep] {
			return fmt.Errorf("dependency %q cannot be in both waits_on (hard_dep) and linear_order", dep)
		}
		target := c.items[dep]
		if target == nil || target.Status == queueStatusCancelled {
			return fmt.Errorf("linear_order dependency %q not found", dep)
		}
	}
	if id == "" {
		return nil
	}
	// Combined cycle check across waits_on (hard_dep) and linear_order.
	return c.checkCombinedCycleLocked(id, waits.dependencies(), linearOrder)
}

func (c *queueCenter) checkCombinedCycleLocked(id string, hardDeps, linearDeps []string) error {
	if id == "" {
		return nil
	}
	seen := make(map[string]bool)
	var stack []string
	stack = append(stack, hardDeps...)
	stack = append(stack, linearDeps...)
	for len(stack) != 0 {
		dep := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if dep == id {
			return errorsNew("dependency cycle detected across waits_on and linear_order")
		}
		if seen[dep] {
			continue
		}
		seen[dep] = true
		if target := c.items[dep]; target != nil {
			stack = append(stack, target.WaitsOn.dependencies()...)
			stack = append(stack, target.LinearOrder...)
		}
	}
	return nil
}

func errorsNew(msg string) error {
	return fmt.Errorf("%s", msg)
}

func parseQueueBool(raw string) (bool, error) {
	switch strings.TrimSpace(raw) {
	case "", "false", "0":
		return false, nil
	case "true", "1":
		return true, nil
	default:
		return false, fmt.Errorf("invalid boolean value %q", raw)
	}
}

// queueTrainSnapshot represents a candidate or ready stacked-PR train.
type queueTrainSnapshot struct {
	TrainID               string   `json:"train_id"`
	Implicit              bool     `json:"implicit,omitempty"`
	Ready                 bool     `json:"ready"`
	Nodes                 []string `json:"nodes"`
	HeadID                string   `json:"head_id,omitempty"`
	TailID                string   `json:"tail_id,omitempty"`
	AllSoloVerified       bool     `json:"all_solo_verified"`
	ExternalDepsSatisfied bool     `json:"external_deps_satisfied"`
	BlockedReasons        []string `json:"blocked_reasons,omitempty"`
	WakeKey               string   `json:"-"`
}

type queueDAGEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"kind"` // "hard_dep" | "linear_order"
}

type queueDAGNode struct {
	ID              string             `json:"id"`
	Title           string             `json:"title,omitempty"`
	Line            string             `json:"line,omitempty"`
	Board           string             `json:"board,omitempty"`
	Owner           string             `json:"owner,omitempty"`
	Status          string             `json:"state"`
	Stage           string             `json:"stage,omitempty"`
	DocOnly         bool               `json:"doc_only,omitempty"`
	TrainID         string             `json:"train_id,omitempty"`
	HardDeps        []string           `json:"hard_deps,omitempty"`
	LinearOrder     []string           `json:"linear_order,omitempty"`
	SoloEvidence    *queueSoloEvidence `json:"solo_evidence,omitempty"`
	RepoRef         *queueRepoRef      `json:"repo_ref,omitempty"`
	BlockedByHard   bool               `json:"blocked_by_hard_dep"`
	AlignReady      bool               `json:"align_ready"`
	SoloReadyToWork bool               `json:"solo_ready_to_work"`
}

type queueDAGIdleWarning struct {
	ItemID  string `json:"item_id"`
	Title   string `json:"title,omitempty"`
	Line    string `json:"line,omitempty"`
	Stage   string `json:"stage"`
	Message string `json:"message"`
}

type queueDAGView struct {
	Nodes        []queueDAGNode        `json:"nodes"`
	Edges        []queueDAGEdge        `json:"edges"`
	Trains       []queueTrainSnapshot  `json:"trains"`
	IdleWarnings []queueDAGIdleWarning `json:"idle_warnings,omitempty"`
}

func overlayLookup(items map[string]*queueItem, overlay map[string]*queueItem, id string) *queueItem {
	if overlay != nil {
		if it, ok := overlay[id]; ok {
			return it
		}
	}
	return items[id]
}

func overlayAllItems(items map[string]*queueItem, overlay map[string]*queueItem) map[string]*queueItem {
	all := make(map[string]*queueItem, len(items)+len(overlay))
	for id, it := range items {
		all[id] = it
	}
	for id, it := range overlay {
		all[id] = it
	}
	return all
}

func hardDepsDoneInMap(all map[string]*queueItem, waits *queueWaits) bool {
	if waits == nil {
		return true
	}
	if waits.Text != "" {
		return false
	}
	for _, depID := range waits.IDs {
		dep := all[depID]
		if dep == nil || dep.Status != queueStatusDone || dep.Result == queueResultBlocked {
			return false
		}
	}
	return true
}

func linearPredSatisfiedForAlignInMap(all map[string]*queueItem, depID string) bool {
	dep := all[depID]
	if dep == nil || dep.Status == queueStatusCancelled || dep.Result == queueResultBlocked {
		return false
	}
	if dep.Stage != "" {
		return queueStageRank(dep.Stage) >= queueStageRank(queueStageAligned)
	}
	return dep.Status == queueStatusDone
}

func itemHeadToken(it *queueItem) string {
	if it == nil {
		return ""
	}
	if it.SoloEvidence != nil && it.SoloEvidence.HeadSHA != "" {
		s := it.SoloEvidence.HeadSHA
		if len(s) > 12 {
			s = s[:12]
		}
		return s
	}
	return fmt.Sprintf("r%d", it.Revision)
}

func queueWaitsEqual(a, b *queueWaits) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil {
		return b.Text == "" && len(b.IDs) == 0
	}
	if b == nil {
		return a.Text == "" && len(a.IDs) == 0
	}
	return a.Text == b.Text && slices.Equal(a.IDs, b.IDs)
}

func topoSortIDs(ids []string, all map[string]*queueItem) []string {
	inSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		inSet[id] = true
	}
	indeg := make(map[string]int, len(ids))
	adj := make(map[string][]string, len(ids))
	for _, id := range ids {
		indeg[id] = 0
	}
	for _, id := range ids {
		it := all[id]
		if it == nil {
			continue
		}
		visited := map[string]bool{id: true}
		addedEdge := make(map[string]bool)
		queue := append(append([]string{}, it.LinearOrder...), it.WaitsOn.dependencies()...)
		for len(queue) > 0 {
			dep := queue[0]
			queue = queue[1:]
			if visited[dep] {
				continue
			}
			visited[dep] = true
			if inSet[dep] {
				if !addedEdge[dep] {
					addedEdge[dep] = true
					adj[dep] = append(adj[dep], id)
					indeg[id]++
				}
				continue
			}
			if anc := all[dep]; anc != nil {
				queue = append(queue, anc.LinearOrder...)
				queue = append(queue, anc.WaitsOn.dependencies()...)
			}
		}
	}
	lessItem := func(a, b string) bool {
		ia, ib := all[a], all[b]
		if ia != nil && ib != nil && ia.Seq != ib.Seq {
			return ia.Seq < ib.Seq
		}
		return a < b
	}
	var ready []string
	for _, id := range ids {
		if indeg[id] == 0 {
			ready = append(ready, id)
		}
	}
	sort.Slice(ready, func(i, j int) bool { return lessItem(ready[i], ready[j]) })
	ordered := make([]string, 0, len(ids))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		ordered = append(ordered, cur)
		for _, nxt := range adj[cur] {
			indeg[nxt]--
			if indeg[nxt] == 0 {
				ready = append(ready, nxt)
				sort.Slice(ready, func(i, j int) bool { return lessItem(ready[i], ready[j]) })
			}
		}
	}
	if len(ordered) < len(ids) {
		placed := make(map[string]bool, len(ordered))
		for _, id := range ordered {
			placed[id] = true
		}
		var rem []string
		for _, id := range ids {
			if !placed[id] {
				rem = append(rem, id)
			}
		}
		sort.Slice(rem, func(i, j int) bool { return lessItem(rem[i], rem[j]) })
		ordered = append(ordered, rem...)
	}
	return ordered
}

func trainWakeHash(trainID string, ordered []string, all map[string]*queueItem) string {
	h := sha256.New()
	h.Write([]byte(trainID))
	for _, id := range ordered {
		h.Write([]byte{'\x00'})
		h.Write([]byte(id))
		h.Write([]byte{':'})
		if it := all[id]; it != nil && it.SoloEvidence != nil {
			h.Write([]byte(it.SoloEvidence.HeadSHA))
		}
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// computeTrains calculates both explicit (train_id != "") and implicit
// (consecutive solo_verified linear_order chains) train candidates.
func computeTrains(all map[string]*queueItem, scope map[string]bool) []queueTrainSnapshot {
	inScope := func(id string) bool {
		return scope == nil || scope[id]
	}

	// 1. Explicit trains grouped by TrainID over ALL non-cancelled items so scoped
	// queries never slice a cross-line/cross-board train and falsely mark it ready.
	explicitGroups := make(map[string][]string)
	explicitInScope := make(map[string]bool)
	for id, it := range all {
		if it == nil || it.Status == queueStatusCancelled || it.TrainID == "" {
			continue
		}
		if it.Status == queueStatusDone && it.Result == queueResultBlocked && it.ResolvedBy != "" {
			continue
		}
		explicitGroups[it.TrainID] = append(explicitGroups[it.TrainID], id)
		if inScope(id) {
			explicitInScope[it.TrainID] = true
		}
	}
	var trainIDs []string
	for tid := range explicitGroups {
		if scope != nil && !explicitInScope[tid] {
			continue
		}
		trainIDs = append(trainIDs, tid)
	}
	sort.Strings(trainIDs)

	trains := make([]queueTrainSnapshot, 0)
	for _, tid := range trainIDs {
		ordered := topoSortIDs(explicitGroups[tid], all)
		memberSet := make(map[string]bool, len(ordered))
		for _, id := range ordered {
			memberSet[id] = true
		}
		allSolo := true
		hasPendingSolo := false
		extSatisfied := true
		var reasons []string
		if len(ordered) < 2 {
			reasons = append(reasons, "train needs at least 2 nodes")
		}
		for _, id := range ordered {
			it := all[id]
			if it.Result == queueResultBlocked {
				extSatisfied = false
				reasons = append(reasons, fmt.Sprintf("%s is blocked", id))
			}
			if queueStageRank(it.Stage) < queueStageRank(queueStageSoloVerified) {
				allSolo = false
				reasons = append(reasons, fmt.Sprintf("%s is in stage %q (< solo_verified)", id, it.Stage))
			} else if it.Stage == queueStageSoloVerified {
				hasPendingSolo = true
			}
			if !hardDepsDoneInMap(all, it.WaitsOn) {
				extSatisfied = false
				reasons = append(reasons, fmt.Sprintf("%s has unfinished hard_dep", id))
			}
			for _, dep := range it.LinearOrder {
				if memberSet[dep] {
					continue
				}
				if !linearPredSatisfiedForAlignInMap(all, dep) {
					extSatisfied = false
					reasons = append(reasons, fmt.Sprintf("%s waits on external linear_order %s", id, dep))
				}
			}
		}
		if allSolo && !hasPendingSolo && len(ordered) >= 2 {
			reasons = append(reasons, "all nodes already aligned or merged")
		}
		snap := queueTrainSnapshot{
			TrainID:               tid,
			Ready:                 len(ordered) >= 2 && allSolo && hasPendingSolo && extSatisfied,
			Nodes:                 ordered,
			AllSoloVerified:       allSolo,
			ExternalDepsSatisfied: extSatisfied,
			BlockedReasons:        reasons,
			WakeKey:               trainWakeHash(tid, ordered, all),
		}
		if len(ordered) > 0 {
			snap.HeadID = ordered[0]
			snap.TailID = ordered[len(ordered)-1]
		}
		trains = append(trains, snap)
	}

	// 2. Implicit trains: ready solo_verified nodes (train_id == "") connected by linear_order.
	// Always evaluate eligibility and fork/join degrees over the full graph first, then
	// filter emitted trains by scope so scoped queries never fabricate trains across forks
	// or truncate/drop valid cross-line/cross-board chains.
	candidates := make(map[string]bool)
	for id, it := range all {
		if it == nil || it.Status == queueStatusCancelled || it.Result == queueResultBlocked || it.TrainID != "" {
			continue
		}
		if it.Stage == queueStageSoloVerified && hardDepsDoneInMap(all, it.WaitsOn) {
			candidates[id] = true
		}
	}
	// Fixed-point filter: a candidate is eligible iff every linear_order predecessor
	// is either already satisfied (>= aligned / done) or another eligible candidate.
	eligible := make(map[string]bool, len(candidates))
	for id := range candidates {
		eligible[id] = true
	}
	for {
		changed := false
		for id := range eligible {
			it := all[id]
			ok := true
			for _, dep := range it.LinearOrder {
				if !eligible[dep] && !linearPredSatisfiedForAlignInMap(all, dep) {
					ok = false
					break
				}
			}
			if !ok {
				delete(eligible, id)
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	// Maximal unambiguously-linear directed chains among eligible nodes:
	// an edge u -> v (v has linear_order on u) belongs to an implicit auto-train
	// only when outDeg(u) == 1 and inDeg(v) == 1 inside the eligible set.
	// Forks (outDeg > 1) and joins (inDeg > 1) require explicit train_id grouping.
	inDeg := make(map[string]int, len(eligible))
	outNext := make(map[string][]string, len(eligible))
	for id := range eligible {
		for _, dep := range all[id].LinearOrder {
			if eligible[dep] {
				inDeg[id]++
				outNext[dep] = append(outNext[dep], id)
			}
		}
	}
	linearNext := make(map[string]string, len(eligible))
	for u, outs := range outNext {
		if len(outs) == 1 && inDeg[outs[0]] == 1 {
			linearNext[u] = outs[0]
		}
	}
	var eligibleIDs []string
	for id := range eligible {
		eligibleIDs = append(eligibleIDs, id)
	}
	sort.Strings(eligibleIDs)
	visited := make(map[string]bool, len(eligible))
	for _, start := range eligibleIDs {
		if visited[start] || inDeg[start] != 0 {
			continue
		}
		if _, ok := linearNext[start]; !ok {
			continue
		}
		var ordered []string
		for cur := start; cur != "" && !visited[cur]; {
			visited[cur] = true
			ordered = append(ordered, cur)
			cur = linearNext[cur]
		}
		if len(ordered) < 2 {
			continue
		}
		if scope != nil {
			anyInScope := false
			for _, id := range ordered {
				if inScope(id) {
					anyInScope = true
					break
				}
			}
			if !anyInScope {
				continue
			}
		}
		tid := "auto:" + ordered[0]
		trains = append(trains, queueTrainSnapshot{
			TrainID:               tid,
			Implicit:              true,
			Ready:                 true,
			Nodes:                 ordered,
			HeadID:                ordered[0],
			TailID:                ordered[len(ordered)-1],
			AllSoloVerified:       true,
			ExternalDepsSatisfied: true,
			WakeKey:               trainWakeHash(tid, ordered, all),
		})
	}
	return trains
}

func dagItemOpen(it *queueItem) bool {
	if it == nil || it.Status == queueStatusCancelled {
		return false
	}
	if it.Stage != "" {
		return it.Stage != queueStageMerged && !(it.Result == queueResultBlocked && it.ResolvedBy != "")
	}
	if it.Status == queueStatusDone && it.Result == queueResultBlocked && it.ResolvedBy == "" {
		return true
	}
	return it.Status != queueStatusDone
}

func (c *queueCenter) dagSnapshot(q url.Values) (queueDAGView, error) {
	board, line := strings.TrimSpace(q.Get("board")), strings.TrimSpace(q.Get("line"))
	if board != "" && !validQueueBoard(board) {
		return queueDAGView{}, fmt.Errorf("unknown board %q", board)
	}
	openOnly, err := parseQueueBool(q.Get("open"))
	if err != nil {
		return queueDAGView{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	scope := make(map[string]bool)
	trainScope := make(map[string]bool)
	var scoped []*queueItem
	for _, it := range c.items {
		if it.Kind == queueKindCompletion {
			continue
		}
		if board != "" && it.Board != board {
			continue
		}
		if line != "" && it.Line != line {
			continue
		}
		if openOnly && !dagItemOpen(it) {
			continue
		}
		trainScope[it.ID] = true
		// Include items that participate in DAG primitives (stage, train, linear_order, or waits_on).
		if it.Stage == "" && it.TrainID == "" && len(it.LinearOrder) == 0 && len(it.WaitsOn.dependencies()) == 0 {
			continue
		}
		scope[it.ID] = true
		scoped = append(scoped, it)
	}
	// Ensure referenced predecessors exist in nodes (no dangling edges) when they belong to the store.
	for i := 0; i < len(scoped); i++ {
		it := scoped[i]
		for _, depID := range it.WaitsOn.dependencies() {
			if !scope[depID] {
				if dep := c.items[depID]; dep != nil && dep.Kind != queueKindCompletion && (!openOnly || dagItemOpen(dep)) {
					scope[depID] = true
					scoped = append(scoped, dep)
				}
			}
		}
		for _, depID := range it.LinearOrder {
			if !scope[depID] {
				if dep := c.items[depID]; dep != nil && dep.Kind != queueKindCompletion && (!openOnly || dagItemOpen(dep)) {
					scope[depID] = true
					scoped = append(scoped, dep)
				}
			}
		}
	}
	sort.Slice(scoped, func(i, j int) bool { return scoped[i].Seq < scoped[j].Seq })

	nodes := make([]queueDAGNode, 0, len(scoped))
	edges := make([]queueDAGEdge, 0)
	var warnings []queueDAGIdleWarning
	for _, it := range scoped {
		hardBlocked := !hardDepsDoneInMap(c.items, it.WaitsOn)
		alignReady := it.Status != queueStatusCancelled && it.Result != queueResultBlocked &&
			it.Stage == queueStageSoloVerified && !hardBlocked
		if alignReady {
			for _, dep := range it.LinearOrder {
				if !linearPredSatisfiedForAlignInMap(c.items, dep) {
					alignReady = false
					break
				}
			}
		}
		soloReady := it.Status != queueStatusDone && it.Status != queueStatusCancelled &&
			it.Stage != "" && queueStageRank(it.Stage) < queueStageRank(queueStageSoloVerified) && !hardBlocked
		if soloReady && it.Status == queueStatusQueued && len(it.LinearOrder) > 0 {
			warnings = append(warnings, queueDAGIdleWarning{
				ItemID:  it.ID,
				Title:   it.Title,
				Line:    it.Line,
				Stage:   it.Stage,
				Message: "无未完成 HardDep 且未达 solo_verified，不得因等待 LinearOrder 停工，应立即并发推进至 Solo-Verified",
			})
		}
		nodes = append(nodes, queueDAGNode{
			ID:              it.ID,
			Title:           it.Title,
			Line:            it.Line,
			Board:           it.Board,
			Owner:           it.Owner,
			Status:          it.Status,
			Stage:           it.Stage,
			DocOnly:         it.DocOnly,
			TrainID:         it.TrainID,
			HardDeps:        append([]string(nil), it.WaitsOn.dependencies()...),
			LinearOrder:     append([]string(nil), it.LinearOrder...),
			SoloEvidence:    it.SoloEvidence.clone(),
			RepoRef:         it.RepoRef.clone(),
			BlockedByHard:   hardBlocked,
			AlignReady:      alignReady,
			SoloReadyToWork: soloReady,
		})
		for _, dep := range it.WaitsOn.dependencies() {
			if scope[dep] {
				edges = append(edges, queueDAGEdge{From: dep, To: it.ID, Kind: "hard_dep"})
			}
		}
		for _, dep := range it.LinearOrder {
			if scope[dep] {
				edges = append(edges, queueDAGEdge{From: dep, To: it.ID, Kind: "linear_order"})
			}
		}
	}
	var tScope map[string]bool
	if board != "" || line != "" || openOnly {
		tScope = trainScope
	}
	trains := computeTrains(c.items, tScope)
	return queueDAGView{
		Nodes:        nodes,
		Edges:        edges,
		Trains:       trains,
		IdleWarnings: warnings,
	}, nil
}

func (c *queueCenter) trainSnapshots(q url.Values) ([]queueTrainSnapshot, error) {
	board, line := strings.TrimSpace(q.Get("board")), strings.TrimSpace(q.Get("line"))
	if board != "" && !validQueueBoard(board) {
		return nil, fmt.Errorf("unknown board %q", board)
	}
	readyOnly, err := parseQueueBool(q.Get("ready"))
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var scope map[string]bool
	if board != "" || line != "" {
		scope = make(map[string]bool)
		for _, it := range c.items {
			if it.Kind == queueKindCompletion {
				continue
			}
			if board != "" && it.Board != board {
				continue
			}
			if line != "" && it.Line != line {
				continue
			}
			scope[it.ID] = true
		}
	}
	var tScope map[string]bool
	if board != "" || line != "" {
		tScope = scope
	}
	trains := computeTrains(c.items, tScope)
	if readyOnly {
		filtered := make([]queueTrainSnapshot, 0, len(trains))
		for _, tr := range trains {
			if tr.Ready {
				filtered = append(filtered, tr)
			}
		}
		return filtered, nil
	}
	return trains, nil
}

// queueDAGEffectsLocked emits idempotent event-driven wakeups for:
// 1. HardDep unblocked (for board cards with Executor == nil)
// 2. Align Ready (linear_order predecessor reached aligned/merged, downstream is solo_verified)
// 3. Train Ready (consecutive solo_verified chain >= 2 with external deps satisfied)
func (c *queueCenter) queueDAGEffectsLocked(prevByID map[string]*queueItem, changes []*queueItem, wakes []queuePendingWake, views map[string]queueView) []queuePendingWake {
	if len(changes) == 0 {
		return wakes
	}
	overlay := make(map[string]*queueItem, len(changes))
	for _, ch := range changes {
		if ch != nil {
			overlay[ch.ID] = ch
		}
	}
	all := overlayAllItems(c.items, overlay)

	// Deterministic iteration order over all items.
	allIDs := make([]string, 0, len(all))
	for id := range all {
		allIDs = append(allIDs, id)
	}
	sort.Strings(allIDs)

	trainTriggerIDs := make(map[string]bool)
	trainTriggerTrainIDs := make(map[string]bool)

	for _, ch := range changes {
		if ch == nil || ch.Kind == queueKindCompletion {
			continue
		}
		prev := prevByID[ch.ID]
		prevDone := prev != nil && prev.Status == queueStatusDone && prev.Result != queueResultBlocked
		nowDone := ch.Status == queueStatusDone && ch.Result != queueResultBlocked
		prevCancelled := prev != nil && prev.Status == queueStatusCancelled
		nowCancelled := ch.Status == queueStatusCancelled
		restored := prevCancelled && !nowCancelled
		prevStage := ""
		if prev != nil {
			prevStage = prev.Stage
		}
		stageChanged := prevStage != ch.Stage
		prevAlignSat := prev != nil && c.linearPredSatisfiedForAlign(prev)
		nowAlignSat := linearPredSatisfiedForAlignInMap(all, ch.ID)
		linearChanged := prev != nil && !slices.Equal(prev.LinearOrder, ch.LinearOrder)
		waitsChanged := prev != nil && !queueWaitsEqual(prev.WaitsOn, ch.WaitsOn)
		unblocked := prev != nil && prev.Result == queueResultBlocked && ch.Result != queueResultBlocked
		prevHead, nowHead := "", ""
		if prev != nil && prev.SoloEvidence != nil {
			prevHead = prev.SoloEvidence.HeadSHA
		}
		if ch.SoloEvidence != nil {
			nowHead = ch.SoloEvidence.HeadSHA
		}
		headChanged := prev != nil && prevHead != nowHead

		// 1. HardDep unblocked wake for board cards (Executor == nil), plus Align Ready wake
		// when a HardDep unblocks a downstream item that is already solo_verified with all LinearOrder satisfied.
		if nowDone && !prevDone {
			for _, depID := range allIDs {
				down := all[depID]
				if down == nil || down.ID == ch.ID || down.Status == queueStatusCancelled || down.Result == queueResultBlocked {
					continue
				}
				if !slices.Contains(down.WaitsOn.dependencies(), ch.ID) {
					continue
				}
				if !hardDepsDoneInMap(all, down.WaitsOn) {
					continue
				}
				target := queueDependencyOwner(down, views)
				if target == nil {
					continue
				}
				if down.Status != queueStatusDone && down.Executor == nil {
					key := fmt.Sprintf("cb:%s:hard_dep_unblocked:%s:r%d", down.ID, ch.ID, ch.Revision)
					prompt := fmt.Sprintf("【HardDep 解除】前置硬依赖 %s（%s）已完成，下游 %s（%s）所有 HardDep 已满足，可立即开工推进。\n详情：GET /v1/queue/items/%s",
						ch.ID, queueSummary(ch.Title), down.ID, queueSummary(down.Title), down.ID)
					if wake := c.prepareCustomWakeLocked(down, target, key, prompt, wakes); wake.receipt != nil || wake.notice != "" {
						wakes = append(wakes, wake)
					}
				}
				if down.Stage == queueStageSoloVerified && len(down.LinearOrder) > 0 {
					allLinSat := true
					for _, linDep := range down.LinearOrder {
						if !linearPredSatisfiedForAlignInMap(all, linDep) {
							allLinSat = false
							break
						}
					}
					if allLinSat {
						key := fmt.Sprintf("cb:%s:align_ready:hard_dep:%s:%s:%s", down.ID, ch.ID, itemHeadToken(down), itemHeadToken(ch))
						prompt := fmt.Sprintf("【Align 就绪】前置硬依赖 %s（%s）已完成，下游 %s（%s，已 Solo-Verified）全部 HardDep 与 LinearOrder 前置均已满足，可立即执行 Align（rebase + 跨仓重钉）。\n详情：GET /v1/queue/items/%s",
							ch.ID, queueSummary(ch.Title), down.ID, queueSummary(down.Title), down.ID)
						if wake := c.prepareCustomWakeLocked(down, target, key, prompt, wakes); wake.receipt != nil || wake.notice != "" {
							wakes = append(wakes, wake)
						}
					}
				}
			}
		}

		// 2a. Align Ready wake when linear_order predecessor enters aligned/merged (or legacy done),
		// updates its head_sha while aligned/merged, or advances from aligned to merged.
		if nowAlignSat && (!prevAlignSat || headChanged || (stageChanged && ch.Stage == queueStageMerged)) {
			trainTriggerIDs[ch.ID] = true
			stageLabel := ch.Stage
			if stageLabel == "" {
				stageLabel = ch.Status
			}
			for _, depID := range allIDs {
				down := all[depID]
				if down == nil || down.ID == ch.ID || down.Status == queueStatusCancelled || down.Result == queueResultBlocked || down.Stage != queueStageSoloVerified {
					continue
				}
				if !slices.Contains(down.LinearOrder, ch.ID) {
					continue
				}
				if !hardDepsDoneInMap(all, down.WaitsOn) {
					continue
				}
				allLinSat := true
				for _, linDep := range down.LinearOrder {
					if !linearPredSatisfiedForAlignInMap(all, linDep) {
						allLinSat = false
						break
					}
				}
				if !allLinSat {
					continue
				}
				target := queueDependencyOwner(down, views)
				if target == nil {
					continue
				}
				key := fmt.Sprintf("cb:%s:align_ready:%s:%s:%s:%s", down.ID, ch.ID, stageLabel, itemHeadToken(down), itemHeadToken(ch))
				prompt := fmt.Sprintf("【Align 就绪】线性前置 %s（%s）已进入 %s，下游 %s（%s，已 Solo-Verified）所有 LinearOrder 前置已落定，可立即执行 Align（rebase + 跨仓重钉）。\n详情：GET /v1/queue/items/%s",
					ch.ID, queueSummary(ch.Title), stageLabel, down.ID, queueSummary(down.Title), down.ID)
				if wake := c.prepareCustomWakeLocked(down, target, key, prompt, wakes); wake.receipt != nil || wake.notice != "" {
					wakes = append(wakes, wake)
				}
			}
		}

		// 2b. Self-Align Ready wake when downstream itself reaches solo_verified (or updates
		// deps/head_sha while solo_verified) and all its LinearOrder predecessors are already aligned/merged.
		if ch.Status != queueStatusCancelled && ch.Result != queueResultBlocked && ch.Stage == queueStageSoloVerified && len(ch.LinearOrder) > 0 &&
			(stageChanged || linearChanged || waitsChanged || unblocked || restored || headChanged || prev == nil) &&
			hardDepsDoneInMap(all, ch.WaitsOn) {
			allLinSat := true
			var predLabels []string
			for _, linDep := range ch.LinearOrder {
				if !linearPredSatisfiedForAlignInMap(all, linDep) {
					allLinSat = false
					break
				}
				st := ""
				var p *queueItem
				if p = all[linDep]; p != nil {
					st = p.Stage
					if st == "" {
						st = p.Status
					}
				}
				predLabels = append(predLabels, linDep+":"+st+":"+itemHeadToken(p))
			}
			if allLinSat {
				if target := queueDependencyOwner(ch, views); target != nil {
					sort.Strings(predLabels)
					key := fmt.Sprintf("cb:%s:align_ready:self:%s:%s", ch.ID, itemHeadToken(ch), strings.Join(predLabels, ","))
					prompt := fmt.Sprintf("【Align 就绪】%s（%s）已达到 solo_verified，且全部 LinearOrder 前置（%s）已落定，可立即执行 Align（rebase + 跨仓重钉）。\n详情：GET /v1/queue/items/%s",
						ch.ID, queueSummary(ch.Title), strings.Join(ch.LinearOrder, ","), ch.ID)
					if wake := c.prepareCustomWakeLocked(ch, target, key, prompt, wakes); wake.receipt != nil || wake.notice != "" {
						wakes = append(wakes, wake)
					}
				}
			}
		}

		// 3. Candidate triggers for Train Ready evaluation (including Eject, Cancel,
		// Stage transitions, unblock, blocker resolution via Follows, fork resolution,
		// LinearOrder/WaitsOn/HeadSHA changes).
		resolvedBlocker := prev != nil && prev.ResolvedBy == "" && ch.ResolvedBy != ""
		if stageChanged || unblocked || restored || resolvedBlocker ||
			(nowDone && !prevDone) ||
			(nowCancelled && !prevCancelled) ||
			(prev == nil && ch.Stage == queueStageSoloVerified) ||
			linearChanged || waitsChanged ||
			(queueStageRank(ch.Stage) >= queueStageRank(queueStageSoloVerified) && headChanged) {
			trainTriggerIDs[ch.ID] = true
		}
		if resolvedBlocker && ch.TrainID != "" {
			trainTriggerTrainIDs[ch.TrainID] = true
		}
		if prev != nil && prev.TrainID != ch.TrainID {
			trainTriggerIDs[ch.ID] = true
			if prev.TrainID != "" {
				trainTriggerTrainIDs[prev.TrainID] = true
			}
			if ch.TrainID != "" {
				trainTriggerTrainIDs[ch.TrainID] = true
			}
		}
		if nowCancelled && !prevCancelled && ch.TrainID != "" {
			trainTriggerTrainIDs[ch.TrainID] = true
		}
	}

	if len(trainTriggerIDs) == 0 && len(trainTriggerTrainIDs) == 0 {
		return wakes
	}

	// Evaluate all ready trains and rely on idempotency key cb:train_ready:<trainID>:<wakeKey>
	// so fork dissolution and transitive external-predecessor transitions never miss wakes.
	trains := computeTrains(all, nil)
	for _, tr := range trains {
		if !tr.Ready {
			continue
		}
		anchor := all[tr.HeadID]
		var target *queueSource
		for _, nid := range tr.Nodes {
			if candidate := queueDependencyOwner(all[nid], views); candidate != nil {
				target = candidate
				if all[nid] != nil && queueTargetValid(all[nid].Source) {
					break
				}
			}
		}
		if anchor == nil || target == nil {
			continue
		}
		var desc []string
		for idx, nid := range tr.Nodes {
			it := all[nid]
			if it == nil {
				continue
			}
			head := ""
			if it.SoloEvidence != nil && it.SoloEvidence.HeadSHA != "" {
				head = it.SoloEvidence.HeadSHA
				if len(head) > 10 {
					head = head[:10]
				}
			}
			pr := ""
			if it.RepoRef != nil && it.RepoRef.PRNumber > 0 {
				pr = fmt.Sprintf(" PR#%d", it.RepoRef.PRNumber)
			}
			desc = append(desc, fmt.Sprintf("%d. %s（%s%s head=%s）", idx+1, nid, queueSummary(it.Title), pr, head))
		}
		key := "cb:train_ready:" + tr.TrainID + ":" + tr.WakeKey
		prompt := fmt.Sprintf("【Train Ready｜%s｜共 %d 件】整列节点已全部 Solo-Verified 且外部前置已满足，可发车执行 Stacked PRs 对齐并仅实测尾节点 %s：\n%s\n0-token 预检：POST /v1/queue/dag/precheck",
			tr.TrainID, len(tr.Nodes), tr.TailID, strings.Join(desc, "\n"))
		if wake := c.prepareCustomWakeLocked(anchor, target, key, prompt, wakes); wake.receipt != nil || wake.notice != "" {
			wakes = append(wakes, wake)
		}
	}
	return wakes
}
