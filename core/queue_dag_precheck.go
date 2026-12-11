package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	queuePrecheckTimeout    = 20 * time.Second
	queuePrecheckCmdTimeout = 4 * time.Second
	queuePrecheckGHMaxConc  = 6
)

var (
	queueGHRepoPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._-]+$`)
	queueGitRefPattern = regexp.MustCompile(`^[A-Za-z0-9._/@^~-]+$`)
)

type queueDAGPrecheckRequest struct {
	Board          string            `json:"board,omitempty"`
	TrainID        string            `json:"train_id,omitempty"`
	ItemIDs        []string          `json:"item_ids,omitempty"`
	RepoDir        string            `json:"repo_dir,omitempty"`
	RepoDirs       map[string]string `json:"repo_dirs,omitempty"`
	CheckGH        bool              `json:"check_gh,omitempty"`
	RequireStacked bool              `json:"require_stacked,omitempty"`
}

type queueDAGPrecheckFinding struct {
	ItemID   string `json:"item_id,omitempty"`
	Severity string `json:"severity"` // "error" | "warning"
	Code     string `json:"code"`
	Message  string `json:"message"`
	Details  any    `json:"details,omitempty"`
}

type queueDAGPrecheckReport struct {
	OK           bool                      `json:"ok"`
	CheckedAt    time.Time                 `json:"checked_at"`
	TrainID      string                    `json:"train_id,omitempty"`
	OrderedIDs   []string                  `json:"ordered_ids"`
	TailID       string                    `json:"tail_id,omitempty"`
	ErrorCount   int                       `json:"error_count"`
	WarningCount int                       `json:"warning_count"`
	Findings     []queueDAGPrecheckFinding `json:"findings"`
}

type queueGitCmdResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

type queueGHStatusCheck struct {
	Context    string `json:"context"`
	Name       string `json:"name"`
	State      string `json:"state"`
	Conclusion string `json:"conclusion"`
	Status     string `json:"status"`
}

type queueGHPRInfo struct {
	State             string               `json:"state"`
	HeadRefOid        string               `json:"headRefOid"`
	HeadRefName       string               `json:"headRefName"`
	BaseRefName       string               `json:"baseRefName"`
	Mergeable         string               `json:"mergeable"`
	StatusCheckRollup []queueGHStatusCheck `json:"statusCheckRollup"`
}

func validQueueGitRef(ref string) bool {
	return ref != "" && !strings.HasPrefix(ref, "-") && !strings.Contains(ref, "..") && queueGitRefPattern.MatchString(ref)
}

type queueGitCeilingKey struct{}

func withQueueGitCeiling(ctx context.Context, roots []string) context.Context {
	var ceilings []string
	seen := make(map[string]bool)
	for _, root := range roots {
		root = strings.TrimSpace(root)
		if root == "" {
			continue
		}
		abs, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		resolved := abs
		if r, rerr := filepath.EvalSymlinks(abs); rerr == nil {
			resolved = r
		}
		parent := filepath.Dir(resolved)
		if parent != "" && parent != resolved && !seen[parent] {
			seen[parent] = true
			ceilings = append(ceilings, parent)
		}
	}
	if len(ceilings) == 0 {
		return ctx
	}
	return context.WithValue(ctx, queueGitCeilingKey{}, strings.Join(ceilings, string(os.PathListSeparator)))
}

func queuePathWithinRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func validateQueueRepoDir(raw string, allowedRoots []string) (string, int, error) {
	dir := strings.TrimSpace(raw)
	if dir == "" || strings.HasPrefix(dir, "-") {
		return "", http.StatusBadRequest, errors.New("invalid repo_dir")
	}
	type resolvedRoot struct {
		clean    string
		resolved string
	}
	configuredRoots := 0
	var roots []resolvedRoot
	for _, root := range allowedRoots {
		root = strings.TrimSpace(root)
		if root == "" {
			continue
		}
		configuredRoots++
		rAbs, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		rAbs = filepath.Clean(rAbs)
		rRes, err := filepath.EvalSymlinks(rAbs)
		if err != nil {
			continue
		}
		roots = append(roots, resolvedRoot{clean: rAbs, resolved: filepath.Clean(rRes)})
	}
	if configuredRoots == 0 {
		return "", http.StatusForbidden, errors.New("local git precheck requires queue_center.allowed_repo_roots to be configured")
	}
	if len(roots) == 0 {
		return "", http.StatusForbidden, errors.New("configured queue_center.allowed_repo_roots has no existing directories")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", http.StatusBadRequest, fmt.Errorf("invalid repo_dir %q: %w", dir, err)
	}
	abs = filepath.Clean(abs)
	// Match the longest allowed root prefix (either raw clean root or its EvalSymlinks root)
	// and return the canonicalized root plus uncleaned remaining path components.
	matchAllowedRoot := func(p string) (string, []string, bool) {
		bestLen := -1
		var bestResolved string
		var bestTail string
		tryPrefix := func(prefix, resolved string) {
			if p == prefix {
				if len(prefix) > bestLen {
					bestLen = len(prefix)
					bestResolved = resolved
					bestTail = ""
				}
				return
			}
			sepPrefix := prefix
			if !strings.HasSuffix(sepPrefix, string(os.PathSeparator)) {
				sepPrefix += string(os.PathSeparator)
			}
			if strings.HasPrefix(p, sepPrefix) && len(prefix) > bestLen {
				bestLen = len(prefix)
				bestResolved = resolved
				bestTail = p[len(sepPrefix):]
			}
		}
		for _, r := range roots {
			tryPrefix(r.clean, r.resolved)
			tryPrefix(r.resolved, r.resolved)
		}
		if bestLen < 0 {
			return "", nil, false
		}
		if bestTail == "" {
			return bestResolved, nil, true
		}
		rawParts := strings.Split(bestTail, string(os.PathSeparator))
		parts := make([]string, 0, len(rawParts))
		for _, part := range rawParts {
			if part == "" || part == "." {
				continue
			}
			parts = append(parts, part)
		}
		return bestResolved, parts, true
	}
	prefixInResolvedRoots := func(p string) bool {
		p = filepath.Clean(p)
		for _, r := range roots {
			if queuePathWithinRoot(r.resolved, p) {
				return true
			}
		}
		return false
	}
	// Resolve component-by-component strictly inside allowed_repo_roots (POSIX RESOLVE_IN_ROOT
	// semantics). Every intermediate component and every symlink target is verified inside
	// allowed_repo_roots before touching the filesystem, eliminating 1-hop, multi-hop, and
	// dangling symlink existence oracles.
	curPrefix, pending, ok := matchAllowedRoot(abs)
	if !ok {
		return "", http.StatusForbidden, fmt.Errorf("repo_dir %q is outside allowed_repo_roots", dir)
	}
	hops := 0
	for len(pending) > 0 {
		comp := pending[0]
		pending = pending[1:]
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			cfi, cerr := os.Lstat(curPrefix)
			if cerr != nil || !cfi.IsDir() {
				return "", http.StatusBadRequest, fmt.Errorf("repo_dir %q is not an accessible directory", dir)
			}
			parent := filepath.Dir(curPrefix)
			if !prefixInResolvedRoots(parent) {
				return "", http.StatusForbidden, fmt.Errorf("repo_dir %q is outside allowed_repo_roots", dir)
			}
			curPrefix = parent
			continue
		}
		next := filepath.Join(curPrefix, comp)
		fi, lerr := os.Lstat(next)
		if lerr != nil {
			return "", http.StatusBadRequest, fmt.Errorf("repo_dir %q is not an accessible directory", dir)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			hops++
			if hops > 40 {
				return "", http.StatusForbidden, fmt.Errorf("repo_dir %q exceeded symlink depth limit", dir)
			}
			target, rerr := os.Readlink(next)
			if rerr != nil {
				return "", http.StatusForbidden, fmt.Errorf("repo_dir %q is outside allowed_repo_roots", dir)
			}
			if filepath.IsAbs(target) {
				newPrefix, targetParts, tok := matchAllowedRoot(target)
				if !tok {
					return "", http.StatusForbidden, fmt.Errorf("repo_dir %q is outside allowed_repo_roots", dir)
				}
				curPrefix = newPrefix
				pending = append(targetParts, pending...)
			} else {
				rawParts := strings.Split(target, string(os.PathSeparator))
				targetParts := make([]string, 0, len(rawParts))
				for _, part := range rawParts {
					if part == "" || part == "." {
						continue
					}
					targetParts = append(targetParts, part)
				}
				pending = append(targetParts, pending...)
			}
			continue
		}
		curPrefix = next
	}
	info, err := os.Stat(curPrefix)
	if err != nil || !info.IsDir() {
		return "", http.StatusBadRequest, fmt.Errorf("repo_dir %q is not an accessible directory", dir)
	}
	return curPrefix, http.StatusOK, nil
}

func runHardenedGit(ctx context.Context, repoDir string, env []string, args ...string) (queueGitCmdResult, error) {
	// Hardened read-only git invocation: disable fsmonitor/hooks/ext transport
	// so repository config cannot trigger unintended execution.
	fullArgs := []string{
		"-c", "core.fsmonitor=false",
		"-c", "core.hooksPath=/dev/null",
		"-c", "protocol.ext.allow=never",
		"-C", repoDir,
	}
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := queueGitCmdResult{Stdout: stdout.String(), Stderr: stderr.String()}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
			return res, nil
		}
		return res, err
	}
	return res, nil
}

func cleanQueueGitEnv(base []string) []string {
	out := make([]string, 0, len(base)+4)
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
			"GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
			"GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT", "GIT_CEILING_DIRECTORIES":
			continue
		}
		out = append(out, kv)
	}
	return append(out,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
	)
}

func defaultQueueGitRunner(ctx context.Context, repoDir string, args ...string) (queueGitCmdResult, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, queuePrecheckCmdTimeout)
	defer cancel()
	env := cleanQueueGitEnv(os.Environ())
	if ceiling, ok := ctx.Value(queueGitCeilingKey{}).(string); ok && ceiling != "" {
		env = append(env, "GIT_CEILING_DIRECTORIES="+ceiling)
	}
	if len(args) > 0 && args[0] == "merge-tree" {
		// Isolate object writes from git merge-tree --write-tree in a temporary
		// object directory with the repository's object store mounted read-only via
		// GIT_ALTERNATE_OBJECT_DIRECTORIES so the target repository is never mutated.
		commonRes, err := runHardenedGit(cmdCtx, repoDir, env, "rev-parse", "--git-common-dir")
		if err != nil {
			return commonRes, err
		}
		if commonRes.ExitCode != 0 {
			return commonRes, nil
		}
		commonDir := strings.TrimSpace(commonRes.Stdout)
		if !filepath.IsAbs(commonDir) {
			commonDir = filepath.Join(repoDir, commonDir)
		}
		tmpObjDir, err := os.MkdirTemp("", "ccq-merge-tree-obj-*")
		if err != nil {
			return queueGitCmdResult{}, fmt.Errorf("create temp git object dir: %w", err)
		}
		defer os.RemoveAll(tmpObjDir)
		altObjDir := filepath.Join(commonDir, "objects")
		if strings.ContainsAny(altObjDir, `:"`) {
			altObjDir = `"` + strings.ReplaceAll(strings.ReplaceAll(altObjDir, `\`, `\\`), `"`, `\"`) + `"`
		}
		env = append(env,
			"GIT_OBJECT_DIRECTORY="+tmpObjDir,
			"GIT_ALTERNATE_OBJECT_DIRECTORIES="+altObjDir,
		)
	}
	return runHardenedGit(cmdCtx, repoDir, env, args...)
}

func defaultQueueGHPRFetcher(ctx context.Context, repo string, prNumber int) (queueGHPRInfo, error) {
	if !queueGHRepoPattern.MatchString(repo) || prNumber <= 0 {
		return queueGHPRInfo{}, fmt.Errorf("invalid github repo %q or pr_number %d", repo, prNumber)
	}
	cmdCtx, cancel := context.WithTimeout(ctx, queuePrecheckCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, "gh", "pr", "view", strconv.Itoa(prNumber),
		"--repo="+repo, "--json", "state,headRefOid,headRefName,baseRefName,mergeable,statusCheckRollup")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return queueGHPRInfo{}, fmt.Errorf("gh pr view %s#%d failed: %s", repo, prNumber, msg)
	}
	var info queueGHPRInfo
	if err := json.Unmarshal(stdout.Bytes(), &info); err != nil {
		return queueGHPRInfo{}, fmt.Errorf("decode gh pr view %s#%d: %w", repo, prNumber, err)
	}
	return info, nil
}

func (r *queueDAGPrecheckReport) add(severity, itemID, code, message string, details any) {
	r.Findings = append(r.Findings, queueDAGPrecheckFinding{
		ItemID:   itemID,
		Severity: severity,
		Code:     code,
		Message:  message,
		Details:  details,
	})
	if severity == "error" {
		r.ErrorCount++
		r.OK = false
	} else {
		r.WarningCount++
	}
}

func (c *queueCenter) dagPrecheck(ctx context.Context, req queueDAGPrecheckRequest) (queueDAGPrecheckReport, int, error) {
	req.Board = strings.TrimSpace(req.Board)
	req.TrainID = strings.TrimSpace(req.TrainID)
	req.RepoDir = strings.TrimSpace(req.RepoDir)
	req.ItemIDs = normalizeQueueIDList(req.ItemIDs)

	if req.Board != "" && !validQueueBoard(req.Board) {
		return queueDAGPrecheckReport{}, http.StatusBadRequest, fmt.Errorf("unknown board %q", req.Board)
	}
	if req.TrainID == "" && len(req.ItemIDs) == 0 && req.Board == "" {
		return queueDAGPrecheckReport{}, http.StatusBadRequest, errors.New("specify train_id, item_ids, or board")
	}

	// Copy allowedRepoRoots without holding lock during filesystem checks.
	c.mu.Lock()
	allowedRoots := append([]string(nil), c.allowedRepoRoots...)
	c.mu.Unlock()
	ctx = withQueueGitCeiling(ctx, allowedRoots)

	resolvedRepoDir := ""
	if req.RepoDir != "" {
		var code int
		var err error
		resolvedRepoDir, code, err = validateQueueRepoDir(req.RepoDir, allowedRoots)
		if err != nil {
			return queueDAGPrecheckReport{}, code, err
		}
	}
	resolvedRepoDirs := make(map[string]string, len(req.RepoDirs))
	for repoKey, rawDir := range req.RepoDirs {
		repoKey = strings.TrimSpace(repoKey)
		if repoKey == "" {
			continue
		}
		resolved, code, err := validateQueueRepoDir(rawDir, allowedRoots)
		if err != nil {
			return queueDAGPrecheckReport{}, code, fmt.Errorf("repo_dirs[%q]: %w", repoKey, err)
		}
		resolvedRepoDirs[repoKey] = resolved
	}

	report := queueDAGPrecheckReport{
		OK:         true,
		CheckedAt:  c.now(),
		TrainID:    req.TrainID,
		OrderedIDs: []string{},
		Findings:   []queueDAGPrecheckFinding{},
	}

	// Snapshot required state under c.mu, then release immediately before any I/O.
	c.mu.Lock()
	var orderedIDs []string
	var missingIDs []string
	switch {
	case len(req.ItemIDs) > 0:
		orderedIDs = append(orderedIDs, req.ItemIDs...)
	case req.TrainID != "":
		trains := computeTrains(c.items, nil)
		for _, tr := range trains {
			if tr.TrainID == req.TrainID {
				orderedIDs = append(orderedIDs, tr.Nodes...)
				break
			}
		}
		if len(orderedIDs) == 0 {
			c.mu.Unlock()
			return queueDAGPrecheckReport{}, http.StatusNotFound, fmt.Errorf("train %q not found", req.TrainID)
		}
	default:
		// Board-wide precheck: inspect open (unmerged, non-cancelled) DAG items with stage >= solo_verified.
		var boardIDs []string
		for id, it := range c.items {
			if it.Board == req.Board && it.Status != queueStatusCancelled &&
				!(it.Status == queueStatusDone && it.Result == queueResultBlocked && it.ResolvedBy != "") &&
				it.Stage != queueStageMerged &&
				queueStageRank(it.Stage) >= queueStageRank(queueStageSoloVerified) {
				boardIDs = append(boardIDs, id)
			}
		}
		orderedIDs = topoSortIDs(boardIDs, c.items)
	}

	snapshots := make(map[string]*queueItem, len(orderedIDs))
	allCopy := make(map[string]*queueItem, len(c.items))
	for id, it := range c.items {
		allCopy[id] = it.clone()
	}
	for _, id := range orderedIDs {
		if it := allCopy[id]; it != nil {
			snapshots[id] = it
		} else {
			missingIDs = append(missingIDs, id)
		}
	}
	gitRun := c.gitRunner
	ghFetch := c.ghPRFetcher
	c.mu.Unlock()

	if gitRun == nil {
		gitRun = defaultQueueGitRunner
	}
	if ghFetch == nil {
		ghFetch = defaultQueueGHPRFetcher
	}

	report.OrderedIDs = orderedIDs
	if len(orderedIDs) > 0 {
		report.TailID = orderedIDs[len(orderedIDs)-1]
	}

	// 1. In-memory stage, evidence, dependency, and ordering checks.
	for _, id := range missingIDs {
		report.add("error", id, "ERR_ITEM_NOT_FOUND", fmt.Sprintf("item %q does not exist", id), nil)
	}

	posInSeq := make(map[string]int, len(orderedIDs))
	for idx, id := range orderedIDs {
		posInSeq[id] = idx
	}

	distinctRepos := make(map[string]bool)
	for _, id := range orderedIDs {
		it := snapshots[id]
		if it == nil || it.Status == queueStatusCancelled || it.Stage == queueStageMerged {
			continue
		}
		if it.RepoRef != nil && it.RepoRef.Repo != "" {
			distinctRepos[it.RepoRef.Repo] = true
		}
	}
	ambiguousSingleRepoDir := resolvedRepoDir != "" && len(distinctRepos) > 1
	warnedAmbiguousRepoDir := false
	warnedMissingRepoDirs := make(map[string]bool)

	repoDirFor := func(it *queueItem) string {
		if it != nil && it.RepoRef != nil && it.RepoRef.Repo != "" {
			if d, ok := resolvedRepoDirs[it.RepoRef.Repo]; ok {
				return d
			}
			if len(resolvedRepoDirs) > 0 && resolvedRepoDir == "" {
				if !warnedMissingRepoDirs[it.RepoRef.Repo] {
					warnedMissingRepoDirs[it.RepoRef.Repo] = true
					report.add("warning", it.ID, "WARN_REPO_DIR_MISSING",
						fmt.Sprintf("repo_dirs does not include local path for repository %q; skipped local git checks", it.RepoRef.Repo), nil)
				}
				return ""
			}
		}
		if ambiguousSingleRepoDir {
			if !warnedAmbiguousRepoDir {
				warnedAmbiguousRepoDir = true
				report.add("warning", "", "WARN_MULTI_REPO_DIR_AMBIGUOUS",
					"items span multiple repositories; pass repo_dirs map instead of single repo_dir for local git checks", nil)
			}
			return ""
		}
		return resolvedRepoDir
	}

	for idx, id := range orderedIDs {
		it := snapshots[id]
		if it == nil {
			continue
		}
		if it.Status == queueStatusCancelled {
			report.add("error", id, "ERR_ITEM_CANCELLED", "item is cancelled", nil)
			continue
		}
		if it.Result == queueResultBlocked {
			report.add("error", id, "ERR_ITEM_BLOCKED", "item is currently blocked", nil)
		}
		if queueStageRank(it.Stage) < queueStageRank(queueStageSoloVerified) {
			report.add("error", id, "ERR_NOT_SOLO_VERIFIED",
				fmt.Sprintf("item stage is %q; must reach solo_verified before Train/Align", it.Stage), nil)
		}
		if missing := it.SoloEvidence.missingSlots(it.DocOnly); len(missing) > 0 {
			report.add("error", id, "ERR_MISSING_EVIDENCE",
				fmt.Sprintf("missing required solo_evidence slots: %s", strings.Join(missing, ", ")),
				map[string]any{"missing": missing})
		}
		if it.WaitsOn != nil && it.WaitsOn.Text != "" {
			report.add("error", id, "ERR_HARD_DEP_UNSATISFIED",
				fmt.Sprintf("item has unresolved waits_on text: %s", it.WaitsOn.Text), nil)
		}
		for _, hd := range it.WaitsOn.dependencies() {
			if depPos, inSeq := posInSeq[hd]; inSeq && depPos > idx {
				report.add("error", id, "ERR_ORDER_INVERSION",
					fmt.Sprintf("hard_dep %s appears after %s in sequence", hd, id), nil)
				continue
			}
			dep := allCopy[hd]
			if dep == nil || dep.Status != queueStatusDone || dep.Result == queueResultBlocked {
				report.add("error", id, "ERR_HARD_DEP_UNSATISFIED",
					fmt.Sprintf("hard_dep %s is not done", hd), nil)
			}
		}
		for _, ld := range it.LinearOrder {
			if depPos, inSeq := posInSeq[ld]; inSeq {
				if depPos > idx {
					report.add("error", id, "ERR_ORDER_INVERSION",
						fmt.Sprintf("linear_order predecessor %s appears after %s in sequence", ld, id), nil)
				}
				continue
			}
			if !linearPredSatisfiedForAlignInMap(allCopy, ld) {
				report.add("error", id, "ERR_LINEAR_ORDER_UNSATISFIED",
					fmt.Sprintf("external linear_order predecessor %s is not aligned or merged", ld), nil)
			}
		}
		// Detect transitive order inversions through intermediate external nodes (A -> M -> C
		// where M is outside orderedIDs and A appears after C in orderedIDs).
		transVisited := map[string]bool{id: true}
		reportedInv := make(map[string]bool)
		var transQueue []string
		for _, dep := range append(append([]string{}, it.WaitsOn.dependencies()...), it.LinearOrder...) {
			if _, inSeq := posInSeq[dep]; inSeq {
				reportedInv[dep] = true
				continue
			}
			if !transVisited[dep] {
				transVisited[dep] = true
				transQueue = append(transQueue, dep)
			}
		}
		for len(transQueue) > 0 {
			cur := transQueue[0]
			transQueue = transQueue[1:]
			anc := allCopy[cur]
			if anc == nil {
				continue
			}
			for _, dep := range append(append([]string{}, anc.WaitsOn.dependencies()...), anc.LinearOrder...) {
				if dep == id || transVisited[dep] {
					continue
				}
				transVisited[dep] = true
				if depPos, inSeq := posInSeq[dep]; inSeq {
					if depPos > idx && !reportedInv[dep] {
						reportedInv[dep] = true
						report.add("error", id, "ERR_ORDER_INVERSION",
							fmt.Sprintf("transitive dependency %s appears after %s in sequence", dep, id), nil)
					}
					continue
				}
				transQueue = append(transQueue, dep)
			}
		}
		if it.RepoRef != nil && it.SoloEvidence != nil &&
			it.RepoRef.HeadSHA != "" && it.SoloEvidence.HeadSHA != "" &&
			!shaPrefixMatch(it.RepoRef.HeadSHA, it.SoloEvidence.HeadSHA) {
			report.add("error", id, "ERR_EVIDENCE_HEAD_DRIFT",
				fmt.Sprintf("repo_ref.head_sha (%s) != solo_evidence.head_sha (%s)", it.RepoRef.HeadSHA, it.SoloEvidence.HeadSHA), nil)
		}
	}

	// 2. Stacked PRs topology & optional local git checks (outside lock, bounded timeout).
	checkCtx, cancel := context.WithTimeout(ctx, queuePrecheckTimeout)
	defer cancel()

	resolvedSHA := make(map[string]string, len(orderedIDs))
	for _, id := range orderedIDs {
		it := snapshots[id]
		if it == nil || it.Status == queueStatusCancelled || it.Stage == queueStageMerged {
			continue
		}
		expectedHead := ""
		if it.SoloEvidence != nil {
			expectedHead = it.SoloEvidence.HeadSHA
		}
		if expectedHead == "" && it.RepoRef != nil {
			expectedHead = it.RepoRef.HeadSHA
		}
		resolvedSHA[id] = expectedHead

		dir := repoDirFor(it)
		if dir != "" {
			if it.RepoRef != nil && it.RepoRef.HeadBranch != "" {
				if !validQueueGitRef(it.RepoRef.HeadBranch) {
					report.add("error", id, "ERR_INVALID_GIT_REF", fmt.Sprintf("invalid head_branch %q", it.RepoRef.HeadBranch), nil)
				} else {
					res, err := gitRun(checkCtx, dir, "rev-parse", "--verify", it.RepoRef.HeadBranch+"^{commit}")
					if err != nil {
						report.add("error", id, "ERR_GIT_FAILED", err.Error(), nil)
					} else if res.ExitCode != 0 {
						report.add("error", id, "ERR_BRANCH_NOT_FOUND",
							fmt.Sprintf("head_branch %q not found in %s", it.RepoRef.HeadBranch, dir), nil)
					} else {
						actual := strings.TrimSpace(res.Stdout)
						if expectedHead != "" && !shaPrefixMatch(actual, expectedHead) {
							report.add("error", id, "ERR_BRANCH_HEAD_DRIFT",
								fmt.Sprintf("branch %q is at %s, expected solo_evidence.head_sha %s", it.RepoRef.HeadBranch, actual, expectedHead),
								map[string]any{"branch": it.RepoRef.HeadBranch, "actual_sha": actual, "expected_sha": expectedHead})
						}
						resolvedSHA[id] = actual
					}
				}
			}
			if it.SoloEvidence != nil && it.SoloEvidence.BaseSHA != "" && resolvedSHA[id] != "" {
				if !validQueueGitRef(it.SoloEvidence.BaseSHA) || !validQueueGitRef(resolvedSHA[id]) {
					report.add("error", id, "ERR_INVALID_GIT_REF", "invalid base_sha or head_sha format", nil)
				} else {
					res, err := gitRun(checkCtx, dir, "merge-base", "--is-ancestor", it.SoloEvidence.BaseSHA, resolvedSHA[id])
					if err != nil {
						report.add("error", id, "ERR_GIT_FAILED", err.Error(), nil)
					} else if res.ExitCode == 1 {
						report.add("error", id, "ERR_NOT_ANCESTOR",
							fmt.Sprintf("base_sha %s is not an ancestor of head_sha %s", it.SoloEvidence.BaseSHA, resolvedSHA[id]), nil)
					} else if res.ExitCode != 0 {
						report.add("error", id, "ERR_GIT_FAILED",
							fmt.Sprintf("git merge-base failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr)), nil)
					}
				}
			}
		}
	}

	// Same-repo Stacked PRs topology & dry-run merge-tree conflict check.
	// For explicit trains / item_ids, follow the sequence order per repo; for board-wide
	// prechecks, walk each item's LinearOrder edges (transitively across merged or other-repo
	// ancestors) so interleaved same-repo chains and cross-repo chains are all verified.
	explicitSeq := req.TrainID != "" || len(req.ItemIDs) > 0
	lastUnmergedByRepo := make(map[string]string)
	sameRepoPrevs := make(map[string][]string, len(orderedIDs))
	findBoardSameRepoPrevs := func(cur *queueItem, curRepo string) []string {
		var prevs []string
		seen := make(map[string]bool)
		added := make(map[string]bool)
		queue := append([]string{}, cur.LinearOrder...)
		queue = append(queue, cur.WaitsOn.dependencies()...)
		for len(queue) > 0 {
			depID := queue[0]
			queue = queue[1:]
			if seen[depID] {
				continue
			}
			seen[depID] = true
			dep := allCopy[depID]
			if dep == nil || dep.Status == queueStatusCancelled {
				continue
			}
			depRepo := ""
			if dep.RepoRef != nil {
				depRepo = dep.RepoRef.Repo
			}
			isMergedOrLegacyDone := dep.Stage == queueStageMerged ||
				(dep.Stage == "" && dep.Status == queueStatusDone && dep.Result != queueResultBlocked)
			if !isMergedOrLegacyDone && depRepo == curRepo {
				if !added[depID] {
					added[depID] = true
					prevs = append(prevs, depID)
				}
				continue
			}
			queue = append(queue, dep.LinearOrder...)
			queue = append(queue, dep.WaitsOn.dependencies()...)
		}
		sort.Slice(prevs, func(i, j int) bool {
			pi, oki := posInSeq[prevs[i]]
			pj, okj := posInSeq[prevs[j]]
			if oki && okj && pi != pj {
				return pi < pj
			}
			if oki != okj {
				return oki
			}
			return prevs[i] < prevs[j]
		})
		return prevs
	}

	reduceSameRepoPrevs := func(prevIDs []string, curRepo string) []string {
		if len(prevIDs) <= 1 {
			return prevIDs
		}
		isStrictAncestor := func(ancID, descID string) bool {
			if ancID == descID {
				return false
			}
			if explicitSeq {
				pi, oki := posInSeq[ancID]
				pj, okj := posInSeq[descID]
				if oki && okj && pi < pj {
					if a := allCopy[ancID]; a != nil && a.RepoRef != nil && a.RepoRef.Repo == curRepo {
						if d := allCopy[descID]; d != nil && d.RepoRef != nil && d.RepoRef.Repo == curRepo {
							return true
						}
					}
				}
			}
			seen := map[string]bool{descID: true}
			q := []string{descID}
			for len(q) > 0 {
				id := q[0]
				q = q[1:]
				it := allCopy[id]
				if it == nil {
					continue
				}
				for _, dep := range it.LinearOrder {
					if dep == ancID {
						return true
					}
					if !seen[dep] {
						seen[dep] = true
						q = append(q, dep)
					}
				}
				for _, dep := range it.WaitsOn.dependencies() {
					if dep == ancID {
						return true
					}
					if !seen[dep] {
						seen[dep] = true
						q = append(q, dep)
					}
				}
			}
			return false
		}
		var reduced []string
		for _, u := range prevIDs {
			redundant := false
			for _, v := range prevIDs {
				if u != v && isStrictAncestor(u, v) {
					redundant = true
					break
				}
			}
			if !redundant {
				reduced = append(reduced, u)
			}
		}
		return reduced
	}

	for _, curID := range orderedIDs {
		cur := snapshots[curID]
		if cur == nil || cur.Status == queueStatusCancelled || cur.Stage == queueStageMerged {
			continue
		}
		curRepo := ""
		if cur.RepoRef != nil {
			curRepo = cur.RepoRef.Repo
		}
		var prevIDs []string
		if explicitSeq {
			seenPrev := make(map[string]bool)
			if prevID := lastUnmergedByRepo[curRepo]; prevID != "" {
				prevIDs = append(prevIDs, prevID)
				seenPrev[prevID] = true
			}
			// Also include external (not in orderedIDs) unmerged same-repo predecessors so
			// single-item Align prechecks and stacked Trains validate against unmerged upstream heads.
			for _, extID := range findBoardSameRepoPrevs(cur, curRepo) {
				if _, inSeq := posInSeq[extID]; inSeq || seenPrev[extID] {
					continue
				}
				seenPrev[extID] = true
				prevIDs = append(prevIDs, extID)
			}
			lastUnmergedByRepo[curRepo] = curID
		} else {
			prevIDs = findBoardSameRepoPrevs(cur, curRepo)
		}
		prevIDs = reduceSameRepoPrevs(prevIDs, curRepo)
		if len(prevIDs) == 0 {
			continue
		}
		sameRepoPrevs[curID] = prevIDs

		mustBeStacked := req.RequireStacked || queueStageRank(cur.Stage) >= queueStageRank(queueStageAligned)
		sev := "warning"
		if mustBeStacked {
			sev = "error"
		}
		dir := repoDirFor(cur)
		curSHA := resolvedSHA[curID]
		for _, prevID := range prevIDs {
			prev := allCopy[prevID]
			if prev == nil {
				continue
			}
			if prev.RepoRef != nil && cur.RepoRef != nil && prev.RepoRef.HeadBranch != "" && cur.RepoRef.BaseBranch != "" &&
				cur.RepoRef.BaseBranch != prev.RepoRef.HeadBranch {
				code := "WARN_NOT_YET_STACKED"
				if mustBeStacked {
					code = "ERR_STACK_BASE_MISMATCH"
				}
				report.add(sev, curID, code,
					fmt.Sprintf("base_branch %q != predecessor %s head_branch %q", cur.RepoRef.BaseBranch, prevID, prev.RepoRef.HeadBranch), nil)
			}
			prevSHA := resolvedSHA[prevID]
			if prevSHA == "" && prev.SoloEvidence != nil {
				prevSHA = prev.SoloEvidence.HeadSHA
			}
			if prevSHA == "" && prev.RepoRef != nil {
				prevSHA = prev.RepoRef.HeadSHA
			}
			if prevSHA == "" && dir != "" && prev.RepoRef != nil && prev.RepoRef.HeadBranch != "" && validQueueGitRef(prev.RepoRef.HeadBranch) {
				if r, rerr := gitRun(checkCtx, dir, "rev-parse", "--verify", prev.RepoRef.HeadBranch+"^{commit}"); rerr == nil && r.ExitCode == 0 {
					prevSHA = strings.TrimSpace(r.Stdout)
					resolvedSHA[prevID] = prevSHA
				}
			}
			if dir != "" && prevSHA != "" && curSHA != "" && validQueueGitRef(prevSHA) && validQueueGitRef(curSHA) {
				anc, err := gitRun(checkCtx, dir, "merge-base", "--is-ancestor", prevSHA, curSHA)
				if err != nil {
					report.add("error", curID, "ERR_GIT_FAILED", err.Error(), nil)
				} else if anc.ExitCode == 1 {
					if mustBeStacked {
						report.add("error", curID, "ERR_STACK_ANCESTOR_MISMATCH",
							fmt.Sprintf("predecessor %s (%s) is not an ancestor of %s (%s)", prevID, prevSHA, curID, curSHA), nil)
					} else {
						report.add("warning", curID, "WARN_NOT_YET_STACKED",
							fmt.Sprintf("predecessor %s (%s) is not yet stacked under %s (%s); running dry-run merge-tree", prevID, shortSHA(prevSHA), curID, shortSHA(curSHA)), nil)
					}
					// Run 0-token read-only dry-run 3-way merge to catch textual conflicts early!
					mt, mtErr := gitRun(checkCtx, dir, "merge-tree", "--write-tree", "--name-only", prevSHA, curSHA)
					if mtErr != nil {
						report.add("warning", curID, "WARN_MERGE_TREE_UNAVAILABLE", mtErr.Error(), nil)
					} else if mt.ExitCode == 1 {
						files := parseMergeTreeConflicts(mt.Stdout)
						report.add("error", curID, "ERR_MERGE_CONFLICT",
							fmt.Sprintf("dry-run merge conflict between %s and %s (%d files)", prevID, curID, len(files)),
							map[string]any{"predecessor": prevID, "conflicts": files})
					} else if mt.ExitCode != 0 {
						report.add("warning", curID, "WARN_MERGE_TREE_FAILED",
							fmt.Sprintf("git merge-tree exited %d: %s", mt.ExitCode, strings.TrimSpace(mt.Stderr)), nil)
					}
				} else if anc.ExitCode != 0 {
					report.add("error", curID, "ERR_GIT_FAILED",
						fmt.Sprintf("git merge-base exited %d: %s", anc.ExitCode, strings.TrimSpace(anc.Stderr)), nil)
				}
			}
		}
	}

	// 3. Optional GitHub PR freshness & ci/public-worker check (bounded concurrency, deterministic order).
	if req.CheckGH {
		type ghFetchResult struct {
			checked bool
			info    queueGHPRInfo
			err     error
		}
		results := make([]ghFetchResult, len(orderedIDs))
		sem := make(chan struct{}, queuePrecheckGHMaxConc)
		var wg sync.WaitGroup
		for i, id := range orderedIDs {
			it := snapshots[id]
			if it == nil || it.Status == queueStatusCancelled {
				continue
			}
			if it.RepoRef == nil || it.RepoRef.Repo == "" || it.RepoRef.PRNumber <= 0 {
				if it.Stage != queueStageMerged {
					report.add("warning", id, "WARN_GH_PR_UNSET",
						"check_gh requested but item has no repo_ref.repo or pr_number; skipped GitHub PR verification", nil)
				}
				continue
			}
			results[i].checked = true
			wg.Add(1)
			go func(idx int, repo string, pr int) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-checkCtx.Done():
					results[idx].err = checkCtx.Err()
					return
				}
				info, err := ghFetch(checkCtx, repo, pr)
				results[idx].info = info
				results[idx].err = err
			}(i, it.RepoRef.Repo, it.RepoRef.PRNumber)
		}
		wg.Wait()

		for i, id := range orderedIDs {
			if !results[i].checked {
				continue
			}
			it := snapshots[id]
			if results[i].err != nil {
				report.add("error", id, "ERR_GH_FETCH_FAILED", results[i].err.Error(), nil)
				continue
			}
			info := results[i].info
			if it.Stage == queueStageMerged {
				if !strings.EqualFold(info.State, "MERGED") {
					report.add("error", id, "ERR_PR_NOT_MERGED",
						fmt.Sprintf("PR %s#%d state is %q (expected MERGED for stage merged)", it.RepoRef.Repo, it.RepoRef.PRNumber, info.State), nil)
				}
			} else if !strings.EqualFold(info.State, "OPEN") {
				report.add("error", id, "ERR_PR_NOT_OPEN",
					fmt.Sprintf("PR %s#%d state is %q (expected OPEN)", it.RepoRef.Repo, it.RepoRef.PRNumber, info.State), nil)
			}
			if it.SoloEvidence != nil && it.SoloEvidence.HeadSHA != "" && info.HeadRefOid != "" &&
				!shaPrefixMatch(info.HeadRefOid, it.SoloEvidence.HeadSHA) {
				report.add("error", id, "ERR_PR_HEAD_DRIFT",
					fmt.Sprintf("PR %s#%d head %s != solo_evidence.head_sha %s", it.RepoRef.Repo, it.RepoRef.PRNumber, info.HeadRefOid, it.SoloEvidence.HeadSHA), nil)
			}
			if strings.EqualFold(info.Mergeable, "CONFLICTING") {
				report.add("error", id, "ERR_PR_CONFLICTING",
					fmt.Sprintf("PR %s#%d is marked CONFLICTING on GitHub", it.RepoRef.Repo, it.RepoRef.PRNumber), nil)
			}
			if it.RepoRef.BaseBranch != "" && info.BaseRefName != "" && info.BaseRefName != it.RepoRef.BaseBranch {
				report.add("error", id, "ERR_PR_BASE_MISMATCH",
					fmt.Sprintf("PR %s#%d base %q != recorded repo_ref.base_branch %q", it.RepoRef.Repo, it.RepoRef.PRNumber, info.BaseRefName, it.RepoRef.BaseBranch), nil)
			}
			if it.RepoRef.HeadBranch != "" && info.HeadRefName != "" && info.HeadRefName != it.RepoRef.HeadBranch {
				report.add("error", id, "ERR_PR_HEAD_BRANCH_MISMATCH",
					fmt.Sprintf("PR %s#%d head_branch %q != recorded repo_ref.head_branch %q", it.RepoRef.Repo, it.RepoRef.PRNumber, info.HeadRefName, it.RepoRef.HeadBranch), nil)
			}
			if prevIDs := sameRepoPrevs[id]; len(prevIDs) > 0 && (req.RequireStacked || queueStageRank(it.Stage) >= queueStageRank(queueStageAligned)) {
				for _, prevID := range prevIDs {
					prev := allCopy[prevID]
					prevHeadBranch := ""
					if prev != nil && prev.RepoRef != nil {
						prevHeadBranch = prev.RepoRef.HeadBranch
					}
					if prevHeadBranch == "" {
						if prevIdx, ok := posInSeq[prevID]; ok && results[prevIdx].checked && results[prevIdx].err == nil {
							prevHeadBranch = results[prevIdx].info.HeadRefName
						}
					}
					if prevHeadBranch != "" && info.BaseRefName != "" && info.BaseRefName != prevHeadBranch {
						report.add("error", id, "ERR_PR_STACK_BASE_MISMATCH",
							fmt.Sprintf("PR %s#%d base %q != same-repo predecessor %s head_branch %q", it.RepoRef.Repo, it.RepoRef.PRNumber, info.BaseRefName, prevID, prevHeadBranch), nil)
					}
				}
			}
			seenPublicWorkerCI := false
			for _, chk := range info.StatusCheckRollup {
				name := chk.Context
				if name == "" {
					name = chk.Name
				}
				if !strings.HasPrefix(name, "ci/public-worker/") {
					continue
				}
				seenPublicWorkerCI = true
				st := strings.ToUpper(chk.State)
				if st == "" {
					st = strings.ToUpper(chk.Conclusion)
				}
				if st == "" {
					st = strings.ToUpper(chk.Status)
				}
				if st != "SUCCESS" {
					report.add("error", id, "ERR_CI_NOT_GREEN",
						fmt.Sprintf("PR %s#%d check %s is %s", it.RepoRef.Repo, it.RepoRef.PRNumber, name, st), nil)
				}
			}
			if !it.DocOnly && it.Stage != queueStageMerged && !seenPublicWorkerCI {
				report.add("error", id, "ERR_CI_MISSING",
					fmt.Sprintf("PR %s#%d has no ci/public-worker/* status checks", it.RepoRef.Repo, it.RepoRef.PRNumber), nil)
			}
		}
	}

	return report, http.StatusOK, nil
}

func shaPrefixMatch(a, b string) bool {
	a, b = strings.ToLower(strings.TrimSpace(a)), strings.ToLower(strings.TrimSpace(b))
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if len(a) >= 7 && len(b) >= 7 {
		return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
	}
	return false
}

func shortSHA(sha string) string {
	if len(sha) > 10 {
		return sha[:10]
	}
	return sha
}

func parseMergeTreeConflicts(stdout string) []string {
	lines := strings.Split(strings.TrimRight(stdout, "\n"), "\n")
	if len(lines) <= 1 {
		return nil
	}
	var files []string
	// Line 0 is the resulting tree OID; subsequent non-empty lines before the blank separator are conflicting file names.
	for _, line := range lines[1:] {
		line = strings.TrimSpace(line)
		if line == "" {
			break
		}
		files = append(files, line)
	}
	return files
}
