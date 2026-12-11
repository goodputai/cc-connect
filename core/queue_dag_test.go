package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func strPtr(s string) *string       { return &s }
func boardPtr(s string) *queueBoard { return &queueBoard{Name: s} }

func mustRawJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return raw
}

func fullSoloEvidence(baseSHA, headSHA string) *queueSoloEvidence {
	return &queueSoloEvidence{
		BaseSHA:    baseSHA,
		HeadSHA:    headSHA,
		ReviewURL:  "https://github.com/goodputai/test/pull/1#issuecomment-1",
		PPURunID:   "run-ppu11-001",
		PPUCluster: "ppu1.1",
	}
}

func TestQueueDAGStageGateAndEvidenceSlots(t *testing.T) {
	dir := t.TempDir()
	env := newQCEnv(t, dir)

	// Invalid stage rejected at enqueue.
	_, code, err := env.c.enqueue(queueEnqueueRequest{
		IdempotencyKey: "dag-bad-stage",
		Board:          boardPtr("A"),
		Line:           "L1",
		Title:          "bad stage",
		Owner:          "ownerA",
		Stage:          "bogus_stage",
	})
	if code != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 for bogus stage, got HTTP %d err=%v", code, err)
	}

	// Code item created in impl stage.
	cardID := env.mustEnqueue("dag-code", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "PR A", "ownerA"
		r.Stage = queueStageImpl
	})

	// Negative control: cannot mark a DAG item done before solo_verified.
	requireQueuePatch(t, env.c, cardID, setQueueState(queueStatusDone, "premature"), http.StatusBadRequest)

	// Negative controls: each missing solo_evidence slot rejects solo_verified.
	incomplete := []struct {
		name string
		ev   *queueSoloEvidence
	}{
		{"nil_evidence", nil},
		{"missing_base_sha", &queueSoloEvidence{HeadSHA: "aaaa111", ReviewURL: "https://x", PPURunID: "r1"}},
		{"missing_head_sha", &queueSoloEvidence{BaseSHA: "bbbb111", ReviewURL: "https://x", PPURunID: "r1"}},
		{"missing_review_url", &queueSoloEvidence{BaseSHA: "bbbb111", HeadSHA: "aaaa111", PPURunID: "r1"}},
		{"missing_ppu_run_id", &queueSoloEvidence{BaseSHA: "bbbb111", HeadSHA: "aaaa111", ReviewURL: "https://x"}},
	}
	for _, tc := range incomplete {
		req := queuePatchRequest{Stage: strPtr(queueStageSoloVerified)}
		if tc.ev != nil {
			req.SoloEvidence = mustRawJSON(t, tc.ev)
		}
		requireQueuePatch(t, env.c, cardID, req, http.StatusBadRequest)
	}

	// Valid transition to solo_verified with all 4 slots succeeds and stamps VerifiedAt.
	ev := fullSoloEvidence("base1111", "head2222")
	got := requireQueuePatch(t, env.c, cardID, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, ev),
		RepoRef: mustRawJSON(t, &queueRepoRef{
			Repo:       "goodputai/dynamo",
			PRNumber:   42,
			BaseBranch: "main",
			HeadBranch: "feat/a",
			BaseSHA:    "base1111",
			HeadSHA:    "head2222",
		}),
	}, http.StatusOK)
	if got.Stage != queueStageSoloVerified || got.SoloEvidence == nil || got.SoloEvidence.VerifiedAt == nil {
		t.Fatalf("expected solo_verified with VerifiedAt, got %+v", got)
	}

	// Doc-only item exempts ppu_run_id, but still requires base_sha + head_sha + review_url.
	docID := env.mustEnqueue("dag-doc", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "Docs PR", "ownerA"
		r.Stage = queueStageImpl
		r.DocOnly = true
	})
	requireQueuePatch(t, env.c, docID, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, &queueSoloEvidence{BaseSHA: "b1", HeadSHA: "h1"}), // missing review_url
	}, http.StatusBadRequest)
	requireQueuePatch(t, env.c, docID, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, &queueSoloEvidence{BaseSHA: "b1", HeadSHA: "h1", ReviewURL: "https://rev"}),
	}, http.StatusOK)

	// Once solo_verified, marking status=完成 succeeds.
	requireQueuePatch(t, env.c, cardID, setQueueState(queueStatusDone, "all verified"), http.StatusOK)

	// Persistence & reload check: restart queueCenter from WAL + snapshots.
	restarted := newQCEnv(t, dir)
	reloaded := restarted.c.lookup(cardID)
	if reloaded == nil || reloaded.Stage != queueStageSoloVerified ||
		reloaded.SoloEvidence == nil || reloaded.SoloEvidence.PPURunID != "run-ppu11-001" ||
		reloaded.RepoRef == nil || reloaded.RepoRef.PRNumber != 42 {
		t.Fatalf("DAG fields did not survive reload: %+v", reloaded)
	}
	reloadedDoc := restarted.c.lookup(docID)
	if reloadedDoc == nil || !reloadedDoc.DocOnly || reloadedDoc.Stage != queueStageSoloVerified {
		t.Fatalf("doc_only DAG item did not survive reload: %+v", reloadedDoc)
	}
}

func TestQueueDAGLinearOrderOrthogonalAndCycleValidation(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	ctx := context.Background()

	nodeA := env.mustEnqueue("node-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "Node A", "ownerA"
		r.Stage = queueStageImpl
	})

	// Node B has ONLY linear_order=[A] (not waits_on) AND an executor: must dispatch immediately!
	nodeB := env.mustEnqueue("node-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "Node B", "ownerB"
		r.Stage = queueStageImpl
		r.LinearOrder = []string{nodeA}
	})

	// Node C has waits_on=[A] (hard_dep) AND an executor: must NOT dispatch while A is unfinished.
	nodeC := env.mustEnqueue("node-c", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L3", "Node C", "ownerC"
		r.Stage = queueStageImpl
		r.WaitsOn = &queueWaits{IDs: []string{nodeA}}
	})

	env.c.step(ctx)
	if sent := env.sentIDs(); !reflect.DeepEqual(sent, []string{nodeB}) {
		t.Fatalf("linear_order must not block dispatch while hard_dep must; sent=%v want=[%s]", sent, nodeB)
	}
	_ = nodeC

	// Reject overlap between waits_on and linear_order.
	_, code, _ := env.c.enqueue(queueEnqueueRequest{
		IdempotencyKey: "overlap",
		Board:          boardPtr("A"),
		Line:           "L4",
		Title:          "Overlap",
		Owner:          "ownerD",
		Stage:          queueStageImpl,
		WaitsOn:        &queueWaits{IDs: []string{nodeA}},
		LinearOrder:    []string{nodeA},
	})
	if code != http.StatusBadRequest {
		t.Fatalf("overlap between waits_on and linear_order must fail 400, got %d", code)
	}

	// Reject combined cycle across waits_on and linear_order: A waits_on B while B linear_order A.
	requireQueuePatch(t, env.c, nodeA, queuePatchRequest{
		WaitsOn: mustRawJSON(t, []string{nodeB}),
	}, http.StatusBadRequest)

	// Reject advancing B to aligned while linear_order predecessor A is still impl.
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{
		Stage:        strPtr(queueStageAligned),
		SoloEvidence: mustRawJSON(t, fullSoloEvidence("b1", "h2")),
	}, http.StatusBadRequest)

	// B CAN reach solo_verified independently while A is still impl (optimistic parallel solo verification!).
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, fullSoloEvidence("b1", "h2")),
	}, http.StatusOK)

	// Still cannot advance B to aligned until A is aligned.
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusBadRequest)

	// Advance A to aligned -> now B can advance to aligned, but NOT merged until A is merged.
	requireQueuePatch(t, env.c, nodeA, queuePatchRequest{
		Stage:        strPtr(queueStageAligned),
		SoloEvidence: mustRawJSON(t, fullSoloEvidence("b1", "h1")),
	}, http.StatusOK)
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusOK)
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{Stage: strPtr(queueStageMerged)}, http.StatusBadRequest)

	// Advance A to merged -> now B can advance to merged.
	requireQueuePatch(t, env.c, nodeA, queuePatchRequest{Stage: strPtr(queueStageMerged)}, http.StatusOK)
	requireQueuePatch(t, env.c, nodeB, queuePatchRequest{Stage: strPtr(queueStageMerged)}, http.StatusOK)
}

func TestQueueDAGEventsHardDepAlignAndTrainReady(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey}

	// 1) HardDep unblocked wake for a card (Executor == nil).
	dep := env.mustEnqueue("hd-dep", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "Interface", "owner1"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("b0", "h0")
		r.Source = src
	})
	downstream := env.mustEnqueue("hd-down", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "Consumer", "owner2"
		r.Stage = queueStageImpl
		r.WaitsOn = &queueWaits{IDs: []string{dep}}
		r.Source = src
	})
	requireQueuePatch(t, env.c, dep, setQueueState(queueStatusDone, "landed"), http.StatusOK)

	hardDepWakes := findCompletionWakes(env.c, "【HardDep 解除】", downstream)
	if len(hardDepWakes) != 1 {
		t.Fatalf("expected 1 HardDep unblocked wake for %s, got %d", downstream, len(hardDepWakes))
	}

	// 2) Explicit 4-node Train (no upper cap!): T-01 = [t1 -> t2 -> t3 -> t4].
	var ids []string
	for i := 0; i < 4; i++ {
		i := i
		id := env.mustEnqueue(fmt.Sprintf("train-node-%d", i), func(r *queueEnqueueRequest) {
			r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
			r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "TrainLine", fmt.Sprintf("PR-%d", i+1), "ownerT"
			r.Stage = queueStageImpl
			r.TrainID = "T-01"
			r.Source = src
			if i > 0 {
				r.LinearOrder = []string{ids[i-1]}
			}
		})
		ids = append(ids, id)
	}

	// Advance first 3 nodes to solo_verified: Train MUST NOT be ready yet.
	for i := 0; i < 3; i++ {
		requireQueuePatch(t, env.c, ids[i], queuePatchRequest{
			Stage:        strPtr(queueStageSoloVerified),
			SoloEvidence: mustRawJSON(t, fullSoloEvidence("base0", fmt.Sprintf("head%d", i+1))),
		}, http.StatusOK)
	}
	if w := findCompletionWakes(env.c, "【Train Ready｜T-01", "T-01"); len(w) != 0 {
		t.Fatalf("train T-01 must not fire before last node reaches solo_verified, got %d wakes", len(w))
	}

	// Advance 4th node to solo_verified: Train Ready fires ONCE!
	requireQueuePatch(t, env.c, ids[3], queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, fullSoloEvidence("base0", "head4")),
	}, http.StatusOK)
	if w := findCompletionWakes(env.c, "【Train Ready｜T-01", "T-01"); len(w) != 1 {
		t.Fatalf("expected 1 Train Ready wake for T-01, got %d", len(w))
	}

	// Re-patching evidence with same head SHA must NOT duplicate the Train Ready wake (idempotent).
	requireQueuePatch(t, env.c, ids[3], queuePatchRequest{Evidence: []string{"extra note"}}, http.StatusOK)
	if w := findCompletionWakes(env.c, "【Train Ready｜T-01", "T-01"); len(w) != 1 {
		t.Fatalf("Train Ready wake must be idempotent, got %d", len(w))
	}

	// 3) Align Ready wake: advancing ids[0] to aligned wakes ids[1] (solo_verified downstream).
	requireQueuePatch(t, env.c, ids[0], queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusOK)
	alignWakes := findCompletionWakes(env.c, "【Align 就绪】", ids[1])
	if len(alignWakes) != 1 {
		t.Fatalf("expected 1 Align Ready wake for %s, got %d", ids[1], len(alignWakes))
	}

	// 4) Implicit auto-train detection & idle warning check via GET /v1/queue/dag and /v1/queue/trains.
	auto1 := env.mustEnqueue("auto-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "AutoLine", "Auto 1", "ownerA"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("base0", "autohead1")
		r.Source = src
	})
	auto2 := env.mustEnqueue("auto-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "AutoLine", "Auto 2", "ownerA"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("base0", "autohead2")
		r.LinearOrder = []string{auto1}
		r.Source = src
	})
	idleCard := env.mustEnqueue("idle-warn", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "AutoLine", "Stuck Impl", "ownerA"
		r.Stage = queueStageImpl
		r.LinearOrder = []string{auto2}
	})

	if w := findCompletionWakes(env.c, "【Train Ready｜auto:"+auto1, "auto:"+auto1); len(w) != 1 {
		t.Fatalf("expected 1 implicit auto-train Ready wake for auto:%s, got %d", auto1, len(w))
	}

	dag, err := env.c.dagSnapshot(map[string][]string{"board": {"A"}, "open": {"true"}})
	if err != nil {
		t.Fatalf("dagSnapshot: %v", err)
	}
	foundAuto := false
	for _, tr := range dag.Trains {
		if tr.TrainID == "auto:"+auto1 && tr.Ready && reflect.DeepEqual(tr.Nodes, []string{auto1, auto2}) {
			foundAuto = true
		}
	}
	if !foundAuto {
		t.Fatalf("expected ready implicit train auto:%s in dagSnapshot, got %+v", auto1, dag.Trains)
	}
	foundIdle := false
	for _, w := range dag.IdleWarnings {
		if w.ItemID == idleCard {
			foundIdle = true
		}
	}
	if !foundIdle {
		t.Fatalf("expected idle warning for %s (impl with only linear_order), got %+v", idleCard, dag.IdleWarnings)
	}
}

func TestQueueDAGPrecheckRealGitAndMockGH(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	repoDir := initTestGitRepo(t)
	mainSHA := gitOut(t, repoDir, "rev-parse", "main")

	// Create branch feat/a touching a.txt (clean).
	gitMust(t, repoDir, "checkout", "-b", "feat/a", "main")
	writeFile(t, filepath.Join(repoDir, "a.txt"), "line1-a\n")
	gitMust(t, repoDir, "add", "a.txt")
	gitMust(t, repoDir, "commit", "-m", "feat a")
	shaA := gitOut(t, repoDir, "rev-parse", "HEAD")

	// Create stacked branch feat/b on top of feat/a touching b.txt (clean stack!).
	gitMust(t, repoDir, "checkout", "-b", "feat/b", "feat/a")
	writeFile(t, filepath.Join(repoDir, "b.txt"), "line1-b\n")
	gitMust(t, repoDir, "add", "b.txt")
	gitMust(t, repoDir, "commit", "-m", "feat b")
	shaB := gitOut(t, repoDir, "rev-parse", "HEAD")

	// Create conflicting branch feat/conflict from main modifying shared.txt differently from feat/c.
	gitMust(t, repoDir, "checkout", "-b", "feat/c1", "main")
	writeFile(t, filepath.Join(repoDir, "shared.txt"), "version-from-c1\n")
	gitMust(t, repoDir, "add", "shared.txt")
	gitMust(t, repoDir, "commit", "-m", "c1 edit shared")
	shaC1 := gitOut(t, repoDir, "rev-parse", "HEAD")

	gitMust(t, repoDir, "checkout", "-b", "feat/c2", "main")
	writeFile(t, filepath.Join(repoDir, "shared.txt"), "version-from-c2\n")
	gitMust(t, repoDir, "add", "shared.txt")
	gitMust(t, repoDir, "commit", "-m", "c2 edit shared")
	shaC2 := gitOut(t, repoDir, "rev-parse", "HEAD")

	// Return to main so working tree is clean on main.
	gitMust(t, repoDir, "checkout", "main")

	env := newQCEnv(t, t.TempDir())
	itemA := env.mustEnqueue("pre-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "PR A", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-clean"
		r.SoloEvidence = fullSoloEvidence(mainSHA, shaA)
		r.RepoRef = &queueRepoRef{
			Repo: "goodputai/test", PRNumber: 101,
			BaseBranch: "main", HeadBranch: "feat/a",
			BaseSHA: mainSHA, HeadSHA: shaA,
		}
	})
	itemB := env.mustEnqueue("pre-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "PR B", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-clean"
		r.LinearOrder = []string{itemA}
		r.SoloEvidence = fullSoloEvidence(shaA, shaB)
		r.RepoRef = &queueRepoRef{
			Repo: "goodputai/test", PRNumber: 102,
			BaseBranch: "feat/a", HeadBranch: "feat/b",
			BaseSHA: shaA, HeadSHA: shaB,
		}
	})

	// 0) Negative control: fail-closed when AllowedRepoRoots is empty.
	if _, code0, err0 := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID: "T-clean",
		RepoDir: repoDir,
	}); err0 == nil || code0 != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden when allowed_repo_roots is empty, got code=%d err=%v", code0, err0)
	}
	env.c.mu.Lock()
	env.c.allowedRepoRoots = []string{repoDir}
	env.c.mu.Unlock()

	// 1) Positive control: clean stacked train passes 0-token git precheck with OK=true!
	rep, code, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID:        "T-clean",
		RepoDir:        repoDir,
		RequireStacked: true,
	})
	if err != nil || code != http.StatusOK || !rep.OK {
		t.Fatalf("clean stacked train precheck failed: code=%d err=%v report=%+v", code, err, rep)
	}
	if !reflect.DeepEqual(rep.OrderedIDs, []string{itemA, itemB}) {
		t.Fatalf("unexpected precheck order: %v", rep.OrderedIDs)
	}

	// 2) Negative control: order inversion when caller passes [itemB, itemA] explicitly.
	repInv, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{itemB, itemA},
	})
	if err != nil || repInv.OK || !hasFinding(repInv, "ERR_ORDER_INVERSION") {
		t.Fatalf("expected ERR_ORDER_INVERSION, got %+v err=%v", repInv, err)
	}

	// 3) Negative control: read-only git merge-tree conflict detection (and working tree untouched!).
	itemC1 := env.mustEnqueue("pre-c1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "PR C1", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-conflict"
		r.SoloEvidence = fullSoloEvidence(mainSHA, shaC1)
		r.RepoRef = &queueRepoRef{BaseBranch: "main", HeadBranch: "feat/c1", BaseSHA: mainSHA, HeadSHA: shaC1}
	})
	itemC2 := env.mustEnqueue("pre-c2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "PR C2", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-conflict"
		r.LinearOrder = []string{itemC1}
		r.SoloEvidence = fullSoloEvidence(mainSHA, shaC2)
		r.RepoRef = &queueRepoRef{BaseBranch: "main", HeadBranch: "feat/c2", BaseSHA: mainSHA, HeadSHA: shaC2}
	})
	_ = itemC2

	repConf, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID: "T-conflict",
		RepoDir: repoDir,
	})
	if err != nil || repConf.OK || !hasFinding(repConf, "ERR_MERGE_CONFLICT") {
		t.Fatalf("expected ERR_MERGE_CONFLICT, got %+v err=%v", repConf, err)
	}
	if status := gitOut(t, repoDir, "status", "--porcelain"); status != "" {
		t.Fatalf("precheck must be read-only, working tree dirtied: %q", status)
	}

	// 4) Negative control: branch head drift after advancing feat/b locally.
	gitMust(t, repoDir, "checkout", "feat/b")
	writeFile(t, filepath.Join(repoDir, "b.txt"), "line1-b\nline2-b\n")
	gitMust(t, repoDir, "add", "b.txt")
	gitMust(t, repoDir, "commit", "-m", "drift b")
	gitMust(t, repoDir, "checkout", "main")

	repDrift, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID: "T-clean",
		RepoDir: repoDir,
	})
	if err != nil || repDrift.OK || !hasFinding(repDrift, "ERR_BRANCH_HEAD_DRIFT") {
		t.Fatalf("expected ERR_BRANCH_HEAD_DRIFT, got %+v err=%v", repDrift, err)
	}

	// 5) Negative control: option-injection ref rejected cleanly without executing git.
	itemEvil := env.mustEnqueue("pre-evil", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L3", "Evil ref", "owner"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(mainSHA, shaA)
		r.RepoRef = &queueRepoRef{BaseBranch: "main", HeadBranch: "--upload-pack=evil", BaseSHA: mainSHA, HeadSHA: shaA}
	})
	repBadRef, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{itemEvil},
		RepoDir: repoDir,
	})
	if err != nil || repBadRef.OK || !hasFinding(repBadRef, "ERR_INVALID_GIT_REF") {
		t.Fatalf("expected ERR_INVALID_GIT_REF for option injection, got %+v err=%v", repBadRef, err)
	}

	// 6) Mock gh PR fetcher: green pass vs red negative controls.
	env.c.ghPRFetcher = func(ctx context.Context, repo string, pr int) (queueGHPRInfo, error) {
		switch pr {
		case 101:
			return queueGHPRInfo{
				State: "OPEN", HeadRefOid: shaA, BaseRefName: "main", Mergeable: "MERGEABLE",
				StatusCheckRollup: []queueGHStatusCheck{{Context: "ci/public-worker/unit", State: "SUCCESS"}},
			}, nil
		case 102:
			return queueGHPRInfo{
				State: "OPEN", HeadRefOid: "deadbeef0000", BaseRefName: "wrong-base", Mergeable: "CONFLICTING",
				StatusCheckRollup: []queueGHStatusCheck{{Context: "ci/public-worker/unit", State: "FAILURE"}},
			}, nil
		default:
			return queueGHPRInfo{}, fmt.Errorf("unexpected PR %d", pr)
		}
	}
	repGHOK, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{itemA},
		CheckGH: true,
	})
	if err != nil || !repGHOK.OK {
		t.Fatalf("expected mock gh pass for itemA, got %+v err=%v", repGHOK, err)
	}
	repGHFail, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{itemB},
		CheckGH: true,
	})
	if err != nil || repGHFail.OK ||
		!hasFinding(repGHFail, "ERR_PR_HEAD_DRIFT") ||
		!hasFinding(repGHFail, "ERR_PR_CONFLICTING") ||
		!hasFinding(repGHFail, "ERR_PR_BASE_MISMATCH") ||
		!hasFinding(repGHFail, "ERR_CI_NOT_GREEN") {
		t.Fatalf("expected all 4 GH drift/conflict/base/CI findings, got %+v err=%v", repGHFail, err)
	}
}

func TestQueueDAGHTTPEndpoints(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	mux := http.NewServeMux()
	env.c.register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	a := env.mustEnqueue("http-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "HTTP A", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-http"
		r.SoloEvidence = fullSoloEvidence("b1", "h1")
	})
	b := env.mustEnqueue("http-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "HTTP B", "owner"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-http"
		r.LinearOrder = []string{a}
		r.SoloEvidence = fullSoloEvidence("b1", "h2")
	})

	// GET /v1/queue/items?stage=solo_verified&train_id=T-http
	resp, err := http.Get(srv.URL + "/v1/queue/items?stage=solo_verified&train_id=T-http")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET items with stage/train filter failed: err=%v resp=%v", err, resp)
	}
	var filtered []queueItem
	if err := json.NewDecoder(resp.Body).Decode(&filtered); err != nil {
		t.Fatalf("decode filtered: %v", err)
	}
	resp.Body.Close()
	if len(filtered) != 2 {
		t.Fatalf("expected 2 items matching stage+train filter, got %d", len(filtered))
	}

	// GET /v1/queue/trains?ready=true
	resp, err = http.Get(srv.URL + "/v1/queue/trains?ready=true")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET trains failed: err=%v resp=%v", err, resp)
	}
	var trains []queueTrainSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&trains); err != nil {
		t.Fatalf("decode trains: %v", err)
	}
	resp.Body.Close()
	if len(trains) != 1 || trains[0].TrainID != "T-http" || !reflect.DeepEqual(trains[0].Nodes, []string{a, b}) {
		t.Fatalf("unexpected /v1/queue/trains response: %+v", trains)
	}

	// POST /v1/queue/dag/precheck
	body := mustRawJSON(t, queueDAGPrecheckRequest{TrainID: "T-http"})
	resp, err = http.Post(srv.URL+"/v1/queue/dag/precheck", "application/json", bytes.NewReader(body))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST precheck failed: err=%v resp=%v", err, resp)
	}
	var report queueDAGPrecheckReport
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatalf("decode precheck: %v", err)
	}
	resp.Body.Close()
	if !report.OK || !reflect.DeepEqual(report.OrderedIDs, []string{a, b}) {
		t.Fatalf("unexpected precheck report: %+v", report)
	}
}

func findCompletionWakes(c *queueCenter, titleNeedle, bodyNeedle string) []*queueItem {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*queueItem
	for _, it := range c.items {
		if it.Kind == queueKindCompletion &&
			strings.Contains(it.Prompt, titleNeedle) &&
			strings.Contains(it.Prompt, bodyNeedle) {
			out = append(out, it)
		}
	}
	return out
}

func hasFinding(rep queueDAGPrecheckReport, code string) bool {
	for _, f := range rep.Findings {
		if f.Code == code {
			return true
		}
	}
	return false
}

func initTestGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	gitMust(t, dir, "init", "-b", "main")
	gitMust(t, dir, "config", "user.name", "test")
	gitMust(t, dir, "config", "user.email", "test@example.com")
	writeFile(t, filepath.Join(dir, "shared.txt"), "base-line\n")
	gitMust(t, dir, "add", "shared.txt")
	gitMust(t, dir, "commit", "-m", "initial")
	return dir
}

func gitMust(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
}

func gitOut(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestQueueDAGSeqNoCollisionOnWakes(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey}
	ev := fullSoloEvidence("1111111", "2222222")

	idA := env.mustEnqueue("seq-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-seq", "Node A", "a"
		r.Stage, r.SoloEvidence, r.TrainID, r.Source = queueStageSoloVerified, ev, "T-seq", src
	})
	idB := env.mustEnqueue("seq-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-seq", "Node B", "b"
		r.Stage, r.LinearOrder, r.TrainID, r.Source = queueStageImpl, []string{idA}, "T-seq", src
	})

	requireQueuePatch(t, env.c, idB, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, ev),
	}, http.StatusOK)

	env.c.mu.Lock()
	defer env.c.mu.Unlock()
	seenSeq := map[int64]string{}
	for id, it := range env.c.items {
		if prev, dup := seenSeq[it.Seq]; dup {
			t.Fatalf("Seq collision detected: %s and %s share Seq=%d", prev, id, it.Seq)
		}
		seenSeq[it.Seq] = id
	}
}

func TestQueueDAGDoneAtSoloVerifiedAndAntiBypassGuards(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	ev := fullSoloEvidence("aaaa1111", "bbbb2222")

	// 1. Mark A solo_verified + 完成; verify A can still advance to aligned -> merged without deadlocking B.
	idA := env.mustEnqueue("guard-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "A", "a"
		r.Stage, r.SoloEvidence = queueStageSoloVerified, ev
	})
	requireQueuePatch(t, env.c, idA, setQueueState(queueStatusDone, "solo ok"), http.StatusOK)

	idB := env.mustEnqueue("guard-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "B", "b"
		r.Stage, r.SoloEvidence, r.LinearOrder = queueStageSoloVerified, ev, []string{idA}
	})

	// Non-DAG edit on finished item A must still be rejected with 409.
	requireQueuePatch(t, env.c, idA, queuePatchRequest{Priority: strPtr("P0")}, http.StatusConflict)
	// DAG-only progression on finished A (solo_verified -> aligned) succeeds!
	requireQueuePatch(t, env.c, idA, queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusOK)
	// Now B can advance to aligned!
	requireQueuePatch(t, env.c, idB, queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusOK)

	// 2. Regressing A back to impl while downstream B is aligned must be rejected with 400!
	requireQueuePatch(t, env.c, idA, queuePatchRequest{Stage: strPtr(queueStageImpl)}, http.StatusBadRequest)

	// 3. Advancing A to merged locks out any further DAG edits (409).
	requireQueuePatch(t, env.c, idA, queuePatchRequest{Stage: strPtr(queueStageMerged)}, http.StatusOK)
	requireQueuePatch(t, env.c, idA, queuePatchRequest{Stage: strPtr(queueStageAligned)}, http.StatusConflict)

	// 4. Clearing Stage to "" on a DAG item must be rejected with 400 (anti-bypass).
	idC := env.mustEnqueue("guard-c", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "C", "c"
		r.Stage = queueStageImpl
	})
	bypass := setQueueState(queueStatusDone, "bypass")
	bypass.Stage = strPtr("")
	requireQueuePatch(t, env.c, idC, bypass, http.StatusBadRequest)

	// 5. Executor turn completion on an impl DAG item must NOT mark it 完成 or unblock HardDep downstream.
	idExec := env.mustEnqueue("guard-exec", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "ExecImpl", "w"
		r.Stage = queueStageImpl
	})
	idHardChild := env.mustEnqueue("guard-child", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "HardChild", "w2"
		r.Stage = queueStageImpl
		r.WaitsOn = &queueWaits{IDs: []string{idExec}}
	})
	env.c.mu.Lock()
	finished := env.c.doneItem(env.c.items[idExec], queueTurnReport{TurnID: "turn-1", Tail: "coding done"}, "")
	env.c.mu.Unlock()
	if finished.Status == queueStatusDone {
		t.Fatalf("doneItem must NOT mark impl DAG item as 完成, got %+v", finished)
	}
	if finished.Executor != nil {
		t.Fatalf("doneItem should release executor when keeping DAG item open")
	}
	env.c.mu.Lock()
	env.c.items[idExec] = finished
	env.c.mu.Unlock()
	snapGuard, err := env.c.dagSnapshot(url.Values{"board": {"A"}})
	if err != nil {
		t.Fatalf("dagSnapshot: %v", err)
	}
	foundHardBlocked := false
	for _, n := range snapGuard.Nodes {
		if n.ID == idHardChild {
			foundHardBlocked = n.BlockedByHard
		}
	}
	if !foundHardBlocked {
		t.Fatalf("HardChild must remain hard-blocked while ExecImpl has not reached solo_verified")
	}

	// 6. Sibling receipt action="done" on an impl DAG item must be rejected.
	idSib := env.mustEnqueue("guard-sib", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-guard", "SibImpl", "w"
		r.Stage = queueStageImpl
	})
	env.c.mu.Lock()
	activeItem := env.c.items[idExec].clone()
	activeItem.DispatchQueue = []queueBrief{{ID: idSib, Revision: env.c.items[idSib].Revision}}
	nextItem := activeItem.clone()
	_, errReceipt := env.c.applyQueueReceiptLocked(activeItem, nextItem, queueTurnReceipt{
		Items: []queueTurnAction{{ID: idSib, Action: "done", Reason: "bypass receipt"}},
	})
	env.c.mu.Unlock()
	if errReceipt == nil || !strings.Contains(errReceipt.Error(), "solo_verified") {
		t.Fatalf("expected sibling receipt done on impl DAG item to fail Solo-Verified gate, got: %v", errReceipt)
	}
}

func TestQueueDAGPartialPatchMergeAndEmptyNormalize(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	ev := fullSoloEvidence("1111aaaa", "2222bbbb")
	ref := &queueRepoRef{
		Repo:       "goodputai/test",
		PRNumber:   55,
		PRURL:      "https://github.com/goodputai/test/pull/55",
		BaseBranch: "main",
		HeadBranch: "feat/55",
		BaseSHA:    "1111aaaa",
		HeadSHA:    "2222bbbb",
	}
	id := env.mustEnqueue("merge-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-merge", "MergeTest", "a"
		r.Stage, r.SoloEvidence, r.RepoRef = queueStageSoloVerified, ev, ref
	})
	orig := env.c.lookup(id)
	if orig == nil || orig.SoloEvidence == nil || orig.SoloEvidence.VerifiedAt == nil {
		t.Fatalf("expected VerifiedAt stamped on solo_verified enqueue")
	}
	origVerifiedAt := *orig.SoloEvidence.VerifiedAt

	// Partial PATCH: only update head_sha and base_branch during Align.
	updated, st, err := env.c.patch(id, queuePatchRequest{
		Stage:        strPtr(queueStageAligned),
		SoloEvidence: mustRawJSON(t, &queueSoloEvidence{BaseSHA: "3333cccc", HeadSHA: "4444dddd"}),
		RepoRef:      mustRawJSON(t, &queueRepoRef{BaseBranch: "feat/prev", BaseSHA: "3333cccc", HeadSHA: "4444dddd"}),
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("partial patch failed: %d %v", st, err)
	}
	if updated.SoloEvidence.ReviewURL != ev.ReviewURL || updated.SoloEvidence.PPURunID != ev.PPURunID || updated.SoloEvidence.PPUCluster != ev.PPUCluster {
		t.Fatalf("partial SoloEvidence PATCH wiped fields: %+v", updated.SoloEvidence)
	}
	if updated.SoloEvidence.VerifiedAt == nil || !updated.SoloEvidence.VerifiedAt.Equal(origVerifiedAt) {
		t.Fatalf("partial SoloEvidence PATCH lost VerifiedAt: %+v", updated.SoloEvidence)
	}
	if updated.RepoRef.Repo != "goodputai/test" || updated.RepoRef.PRNumber != 55 || updated.RepoRef.HeadBranch != "feat/55" || updated.RepoRef.BaseBranch != "feat/prev" || updated.RepoRef.HeadSHA != "4444dddd" {
		t.Fatalf("partial RepoRef PATCH wiped or missed fields: %+v", updated.RepoRef)
	}

	// Empty solo_evidence {} normalizes to nil.
	if (&queueSoloEvidence{}).normalize() != nil {
		t.Fatalf("empty queueSoloEvidence must normalize to nil")
	}
}

func TestQueueDAGEventWakesSelfAlignEjectCancelForkJoinAndSnapshotConsistency(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey}
	ev := fullSoloEvidence("aaaa1111", "bbbb2222")

	// 1. Self-Align Ready: A is ALREADY aligned, then B reaches solo_verified -> B wakes with Align Ready!
	idA := env.mustEnqueue("self-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-wake", "UpstreamA", "a"
		r.Stage, r.SoloEvidence, r.Source = queueStageAligned, ev, src
	})
	idB := env.mustEnqueue("self-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-wake", "DownstreamB", "b"
		r.Stage, r.LinearOrder, r.Source = queueStageImpl, []string{idA}, src
	})
	requireQueuePatch(t, env.c, idB, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, ev),
	}, http.StatusOK)
	if wakes := findCompletionWakes(env.c, "【Align 就绪】", idB); len(wakes) != 1 {
		t.Fatalf("expected 1 self-Align Ready wake for %s, got %d", idB, len(wakes))
	}

	// 2. Eject (PATCH train_id="") unblocks explicit train T-eject -> emits Train Ready!
	e1 := env.mustEnqueue("ej-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "E1", "a"
		r.Stage, r.SoloEvidence, r.TrainID, r.Source = queueStageSoloVerified, ev, "T-eject", src
	})
	e2 := env.mustEnqueue("ej-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "E2", "b"
		r.Stage, r.LinearOrder, r.TrainID, r.Source = queueStageImpl, []string{e1}, "T-eject", src
	})
	e3 := env.mustEnqueue("ej-3", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "E3-broken", "c"
		r.Stage, r.LinearOrder, r.TrainID, r.Source = queueStageImpl, []string{e2}, "T-eject", src
	})
	requireQueuePatch(t, env.c, e2, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, ev),
	}, http.StatusOK)
	if wakes := findCompletionWakes(env.c, "Train Ready", "T-eject"); len(wakes) != 0 {
		t.Fatalf("T-eject should not be ready while E3 is in impl, got %d wakes", len(wakes))
	}
	requireQueuePatch(t, env.c, e3, queuePatchRequest{TrainID: strPtr("")}, http.StatusOK)
	if wakes := findCompletionWakes(env.c, "Train Ready", "T-eject"); len(wakes) != 1 {
		t.Fatalf("expected Train Ready wake for T-eject after ejecting E3, got %d", len(wakes))
	}

	// 3. Cancelling a blocking train member wakes Train Ready AND linear_order cancel prompt names cancelled ID!
	c1 := env.mustEnqueue("can-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "C1", "a"
		r.Stage, r.SoloEvidence, r.TrainID, r.Source = queueStageSoloVerified, ev, "T-cancel", src
	})
	c2 := env.mustEnqueue("can-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "C2", "b"
		r.Stage, r.LinearOrder, r.TrainID, r.Source = queueStageImpl, []string{c1}, "T-cancel", src
	})
	c3 := env.mustEnqueue("can-3", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "C3-block", "c"
		r.Stage, r.LinearOrder, r.TrainID, r.Source = queueStageImpl, []string{c2}, "T-cancel", src
	})
	c4 := env.mustEnqueue("can-4", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "C4-after", "d"
		r.Stage, r.LinearOrder, r.Source = queueStageImpl, []string{c3}, src
	})
	requireQueuePatch(t, env.c, c2, queuePatchRequest{
		Stage:        strPtr(queueStageSoloVerified),
		SoloEvidence: mustRawJSON(t, ev),
	}, http.StatusOK)
	if wakes := findCompletionWakes(env.c, "Train Ready", "T-cancel"); len(wakes) != 0 {
		t.Fatalf("T-cancel should not be ready while C3 is in impl, got %d wakes", len(wakes))
	}
	if _, st, err := env.c.cancel(c3, "dropped"); err != nil || st != http.StatusOK {
		t.Fatalf("cancel C3: %d %v", st, err)
	}
	if wakes := findCompletionWakes(env.c, "Train Ready", "T-cancel"); len(wakes) != 1 {
		t.Fatalf("expected Train Ready wake for T-cancel after cancelling C3, got %d", len(wakes))
	}
	if wakes := findCompletionWakes(env.c, "【LinearOrder 前置取消】", c3); len(wakes) != 1 || !strings.Contains(wakes[0].Prompt, c4) {
		t.Fatalf("expected linear_order cancel wake naming both %s and %s, got %d", c3, c4, len(wakes))
	}

	// 4. Fork/join diamond must NOT collapse into a single implicit auto-train.
	f1 := env.mustEnqueue("fk-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-fork", "Root", "a"
		r.Stage, r.SoloEvidence = queueStageSoloVerified, ev
	})
	f2 := env.mustEnqueue("fk-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-fork", "Left", "b"
		r.Stage, r.SoloEvidence, r.LinearOrder = queueStageSoloVerified, ev, []string{f1}
	})
	f3 := env.mustEnqueue("fk-3", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-fork", "Right", "c"
		r.Stage, r.SoloEvidence, r.LinearOrder = queueStageSoloVerified, ev, []string{f1}
	})
	_ = env.mustEnqueue("fk-4", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-fork", "Join", "d"
		r.Stage, r.SoloEvidence, r.LinearOrder = queueStageSoloVerified, ev, []string{f2, f3}
	})
	trainsB, err := env.c.trainSnapshots(url.Values{"board": {"B"}})
	if err != nil {
		t.Fatalf("trainSnapshots B: %v", err)
	}
	if len(trainsB) != 0 {
		t.Fatalf("fork/join diamond must not collapse into implicit auto-train, got %+v", trainsB)
	}

	// 5. /dag?open=true and /trains agree on merged+done prefix train, and no dangling edges for legacy predecessor.
	leg := env.mustEnqueue("dh-leg", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-dh", "Legacy", "x"
	})
	m1 := env.mustEnqueue("dh-m1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-dh", "M1", "a"
		r.Stage, r.SoloEvidence, r.TrainID = queueStageMerged, ev, "T-dh"
	})
	requireQueuePatch(t, env.c, m1, setQueueState(queueStatusDone, "merged"), http.StatusOK)
	_ = env.mustEnqueue("dh-m2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-dh", "M2", "b"
		r.Stage, r.SoloEvidence, r.TrainID, r.LinearOrder = queueStageSoloVerified, ev, "T-dh", []string{m1, leg}
	})

	dagOpen, err := env.c.dagSnapshot(url.Values{"board": {"DH"}, "open": {"true"}})
	if err != nil {
		t.Fatalf("dagSnapshot DH open: %v", err)
	}
	trainsDH, err := env.c.trainSnapshots(url.Values{"board": {"DH"}})
	if err != nil {
		t.Fatalf("trainSnapshots DH: %v", err)
	}
	if len(dagOpen.Trains) != len(trainsDH) || len(dagOpen.Trains) != 1 || dagOpen.Trains[0].Ready != trainsDH[0].Ready {
		t.Fatalf("/dag?open=true trains (%+v) != /trains (%+v)", dagOpen.Trains, trainsDH)
	}
	nodeSet := map[string]bool{}
	for _, n := range dagOpen.Nodes {
		nodeSet[n.ID] = true
	}
	for _, e := range dagOpen.Edges {
		if !nodeSet[e.From] || !nodeSet[e.To] {
			t.Fatalf("dangling edge in /dag snapshot: %+v (nodes=%v)", e, nodeSet)
		}
	}
}

func TestQueueDAGPrecheckMultiRepoMergedPrefixCIAndAllowedRoots(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	repo1 := initTestGitRepo(t)
	repo2 := initTestGitRepo(t)

	// repo1: main -> feat/r1-a -> feat/r1-c
	base1 := gitOut(t, repo1, "rev-parse", "HEAD")
	gitMust(t, repo1, "checkout", "-b", "feat/r1-a")
	writeFile(t, filepath.Join(repo1, "a.txt"), "a\n")
	gitMust(t, repo1, "add", "a.txt")
	gitMust(t, repo1, "commit", "-m", "r1-a")
	shaR1A := gitOut(t, repo1, "rev-parse", "HEAD")

	gitMust(t, repo1, "checkout", "-b", "feat/r1-c")
	writeFile(t, filepath.Join(repo1, "c.txt"), "c\n")
	gitMust(t, repo1, "add", "c.txt")
	gitMust(t, repo1, "commit", "-m", "r1-c")
	shaR1C := gitOut(t, repo1, "rev-parse", "HEAD")

	// repo2: main -> feat/r2-b
	base2 := gitOut(t, repo2, "rev-parse", "HEAD")
	gitMust(t, repo2, "checkout", "-b", "feat/r2-b")
	writeFile(t, filepath.Join(repo2, "b.txt"), "b\n")
	gitMust(t, repo2, "add", "b.txt")
	gitMust(t, repo2, "commit", "-m", "r2-b")
	shaR2B := gitOut(t, repo2, "rev-parse", "HEAD")

	// Multi-repo train: A(repo1) -> B(repo2) -> C(repo1)
	idA := env.mustEnqueue("mr-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-mr", "R1-A", "a"
		r.Stage, r.TrainID = queueStageSoloVerified, "T-mr"
		r.SoloEvidence = fullSoloEvidence(base1, shaR1A)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo1", PRNumber: 1, BaseBranch: "main", HeadBranch: "feat/r1-a", BaseSHA: base1, HeadSHA: shaR1A}
	})
	idB := env.mustEnqueue("mr-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-mr", "R2-B", "b"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-mr", []string{idA}
		r.SoloEvidence = fullSoloEvidence(base2, shaR2B)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo2", PRNumber: 2, BaseBranch: "main", HeadBranch: "feat/r2-b", BaseSHA: base2, HeadSHA: shaR2B}
	})
	_ = env.mustEnqueue("mr-c", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-mr", "R1-C", "c"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-mr", []string{idB}
		r.SoloEvidence = fullSoloEvidence(shaR1A, shaR1C)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo1", PRNumber: 3, BaseBranch: "feat/r1-a", HeadBranch: "feat/r1-c", BaseSHA: shaR1A, HeadSHA: shaR1C}
	})

	// 1. With RepoDirs + RequireStacked: PASSES because C stacks cleanly on same-repo predecessor A!
	env.c.mu.Lock()
	env.c.allowedRepoRoots = []string{repo1, repo2}
	env.c.mu.Unlock()
	rep, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID:        "T-mr",
		RepoDirs:       map[string]string{"goodputai/repo1": repo1, "goodputai/repo2": repo2},
		RequireStacked: true,
	})
	if err != nil || st != http.StatusOK || !rep.OK {
		t.Fatalf("multi-repo precheck with RepoDirs should pass, got st=%d err=%v rep=%+v", st, err, rep)
	}

	// 1b. With partial RepoDirs (omitting repo2): emits WARN_REPO_DIR_MISSING!
	repMissing, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID:  "T-mr",
		RepoDirs: map[string]string{"goodputai/repo1": repo1},
	})
	if err != nil || st != http.StatusOK || !repMissing.OK || !hasFinding(repMissing, "WARN_REPO_DIR_MISSING") {
		t.Fatalf("expected WARN_REPO_DIR_MISSING for unmapped repo2, got st=%d err=%v rep=%+v", st, err, repMissing)
	}

	// 2. With single RepoDir on multi-repo train: emits WARN_MULTI_REPO_DIR_AMBIGUOUS instead of falsely failing repo2 branch!
	repWarn, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID: "T-mr",
		RepoDir: repo1,
	})
	if err != nil || st != http.StatusOK || !repWarn.OK || !hasFinding(repWarn, "WARN_MULTI_REPO_DIR_AMBIGUOUS") {
		t.Fatalf("expected WARN_MULTI_REPO_DIR_AMBIGUOUS warning, got st=%d err=%v rep=%+v", st, err, repWarn)
	}

	// 3. AllowedRepoRoots enforcement: outside allowed root -> 403 Forbidden.
	env.c.mu.Lock()
	env.c.allowedRepoRoots = []string{repo1}
	env.c.mu.Unlock()
	if _, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{TrainID: "T-mr", RepoDir: repo2}); err == nil || st != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for repo_dir outside allowedRepoRoots, got %d %v", st, err)
	}
	env.c.mu.Lock()
	env.c.allowedRepoRoots = []string{repo1, repo2}
	env.c.mu.Unlock()

	// 4. Merged prefix in streaming train: [M1(merged, deleted branch), M2(solo_verified on main)] passes!
	idM1 := env.mustEnqueue("mp-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-mp", "MergedPrefix", "a"
		r.Stage, r.TrainID = queueStageMerged, "T-mp"
		r.SoloEvidence = fullSoloEvidence(base1, "deadbeef1234")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo1", PRNumber: 10, BaseBranch: "main", HeadBranch: "feat/deleted", BaseSHA: base1, HeadSHA: "deadbeef1234"}
	})
	_ = env.mustEnqueue("mp-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-mp", "ActiveNext", "b"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-mp", []string{idM1}
		r.SoloEvidence = fullSoloEvidence(base1, shaR1A)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo1", PRNumber: 11, BaseBranch: "main", HeadBranch: "feat/r1-a", BaseSHA: base1, HeadSHA: shaR1A}
	})
	repMP, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID:        "T-mp",
		RepoDir:        repo1,
		RequireStacked: true,
	})
	if err != nil || st != http.StatusOK || !repMP.OK {
		t.Fatalf("streaming train with merged prefix should pass, got st=%d err=%v rep=%+v", st, err, repMP)
	}

	// 5. CheckGH: missing ci/public-worker/* on non-doc_only PR -> ERR_CI_MISSING!
	env.c.mu.Lock()
	env.c.ghPRFetcher = func(_ context.Context, repo string, pr int) (queueGHPRInfo, error) {
		return queueGHPRInfo{
			State:       "OPEN",
			HeadRefOid:  shaR1A,
			HeadRefName: "feat/r1-a",
			BaseRefName: "main",
			Mergeable:   "MERGEABLE",
		}, nil
	}
	env.c.mu.Unlock()
	repCI, st, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		Board:   "B",
		CheckGH: true,
	})
	if err != nil || st != http.StatusOK || repCI.OK || !hasFinding(repCI, "ERR_CI_MISSING") {
		t.Fatalf("expected ERR_CI_MISSING for non-doc_only PR without ci/public-worker/* checks, got st=%d err=%v rep=%+v", st, err, repCI)
	}
}

func countGitObjects(t *testing.T, repoDir string) int {
	t.Helper()
	objRoot := filepath.Join(repoDir, ".git", "objects")
	count := 0
	err := filepath.Walk(objRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk git objects: %v", err)
	}
	return count
}

func TestQueueDAGRound2Fixes(t *testing.T) {
	env := newQCEnv(t, t.TempDir())

	// 1. Coalesce rejected on DAG stage item enqueue & coalescibleNotification() false for DAG items.
	_, st, err := env.c.enqueue(queueEnqueueRequest{
		IdempotencyKey: "r2-coal-dag",
		Instance:       qcLocal, Project: qcProject, SessionKey: qcKey, Prompt: "run",
		Stage:    queueStageImpl,
		Coalesce: true,
	})
	if err == nil || st != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting coalesce on DAG item, got st=%d err=%v", st, err)
	}
	if (&queueItem{Kind: queueKindOrder, Coalesce: true, Stage: queueStageImpl}).coalescibleNotification() {
		t.Fatalf("coalescibleNotification must be false for DAG items")
	}

	// 2. doneItem Solo-Verified gate revert wakes Source when WakeSourceOnFinish=true AND late-done leaves Executor==nil.
	idGate := env.mustEnqueue("r2-gate-wake", func(r *queueEnqueueRequest) {
		r.Prompt = "implement feature"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.WakeSourceOnFinish = true
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-r2", "GateWake", "alice"
		r.Stage = queueStageImpl
	})
	env.c.mu.Lock()
	itGate := env.c.items[idGate]
	nowGate := env.c.now()
	itGate.Status = queueStatusRunning
	itGate.DispatchedAt = &nowGate
	itGate.Attempt = "att-1"
	itGate.TurnID = "turn-1"
	env.c.mu.Unlock()
	if code, err := env.c.report(idGate, "finished", queueTurnReport{
		Attempt: "att-1", TurnID: "turn-1", Status: queueReportDone, Tail: "finished turn without solo_verified",
	}); err != nil || code != http.StatusOK {
		t.Fatalf("report gate-revert failed: code=%d err=%v", code, err)
	}
	env.c.mu.Lock()
	gotGate := env.c.items[idGate].clone()
	foundGateWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, idGate) && strings.Contains(it.Prompt, "solo_verified gate:") {
			foundGateWake = true
		}
	}
	env.c.mu.Unlock()
	if gotGate.Status != queueStatusQueued || gotGate.Executor != nil || !foundGateWake {
		t.Fatalf("expected queued+unassigned+wake with solo_verified gate reason, got status=%s exec=%v wake=%v", gotGate.Status, gotGate.Executor, foundGateWake)
	}
	// Late done on gate-reverted item must NOT re-attach Executor.
	idLate := env.mustEnqueue("r2-late-gate", func(r *queueEnqueueRequest) {
		r.Prompt = "implement late"
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-r2", "LateGate", "alice"
		r.Stage = queueStageReviewLoop
	})
	env.c.mu.Lock()
	itLate := env.c.items[idLate]
	itLate.Status = queueStatusQueued
	itLate.Executor = nil
	itLate.LastError = "lost-finish: timeout"
	itLate.Attempt = "att-lost"
	itLate.TurnID = "turn-lost"
	env.c.mu.Unlock()
	if code, err := env.c.report(idLate, "finished", queueTurnReport{
		Attempt: "att-lost", TurnID: "turn-lost", Status: queueReportDone, Tail: "late finish",
	}); err != nil || code != http.StatusOK {
		t.Fatalf("late report failed: code=%d err=%v", code, err)
	}
	env.c.mu.Lock()
	gotLate := env.c.items[idLate].clone()
	env.c.mu.Unlock()
	if gotLate.Status != queueStatusQueued || gotLate.Executor != nil {
		t.Fatalf("late gate-reverted item must remain queued with Executor==nil, got status=%s exec=%v", gotLate.Status, gotLate.Executor)
	}

	// 3. Blocked result, WaitsOn.Text, and cancelled solo_verified consistency across scheduler/DAG/trains/precheck.
	idBlk := env.mustEnqueue("r2-blk", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-blk", "BlockedNode", "a"
		r.Stage, r.TrainID = queueStageSoloVerified, "T-blk"
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	idBlk2 := env.mustEnqueue("r2-blk2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-blk", "DownstreamNode", "b"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-blk", []string{idBlk}
		r.SoloEvidence = fullSoloEvidence("bbbb2222", "cccc3333")
	})
	idDepBlk := env.mustEnqueue("r2-dep-blk", func(r *queueEnqueueRequest) {
		r.Prompt = "wait on blocked"
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-blk", "HardDepChild", "c"
		r.WaitsOn = &queueWaits{IDs: []string{idBlk}}
	})
	env.c.mu.Lock()
	env.c.items[idBlk].Status = queueStatusDone
	env.c.items[idBlk].Result = queueResultBlocked
	depDone := env.c.dependenciesDoneLocked(env.c.items[idDepBlk].WaitsOn)
	env.c.mu.Unlock()
	if depDone {
		t.Fatalf("dependenciesDoneLocked must be false when hard dep has Result==阻塞")
	}
	snapBlk, _ := env.c.dagSnapshot(url.Values{"board": {"B"}})
	for _, n := range snapBlk.Nodes {
		if n.ID == idBlk && n.AlignReady {
			t.Fatalf("blocked item must not have AlignReady=true")
		}
	}
	for _, tr := range snapBlk.Trains {
		if tr.TrainID == "T-blk" && tr.Ready {
			t.Fatalf("train containing blocked item must not be Ready=true: %+v", tr)
		}
	}
	repBlk, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{TrainID: "T-blk"})
	if err != nil || repBlk.OK || !hasFinding(repBlk, "ERR_ITEM_BLOCKED") {
		t.Fatalf("expected ERR_ITEM_BLOCKED in precheck, got %+v err=%v", repBlk, err)
	}
	// WaitsOn.Text (legacy/blocked-reply wait) blocks aligned stage & precheck; cancelled solo_verified has AlignReady=false when open=false.
	idTextWait := env.mustEnqueue("r2-text-wait", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-tw", "TextWait", "a"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	env.c.mu.Lock()
	env.c.items[idTextWait].WaitsOn = &queueWaits{Text: "waiting on external approval"}
	env.c.mu.Unlock()
	alignedStage := queueStageAligned
	if _, st, err := env.c.patch(idTextWait, queuePatchRequest{Stage: &alignedStage}); err == nil || st != http.StatusBadRequest {
		t.Fatalf("expected 400 advancing item with waits_on text to aligned, got st=%d err=%v", st, err)
	}
	repTW, _, err := env.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{ItemIDs: []string{idTextWait}})
	if err != nil || repTW.OK || !hasFinding(repTW, "ERR_HARD_DEP_UNSATISFIED") {
		t.Fatalf("expected ERR_HARD_DEP_UNSATISFIED for waits_on text, got %+v err=%v", repTW, err)
	}
	idCanc := env.mustEnqueue("r2-canc-solo", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-canc", "CancSolo", "a"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	if _, st, err := env.c.cancel(idCanc, "cancelled"); err != nil || st != http.StatusOK {
		t.Fatalf("cancel failed: st=%d err=%v", st, err)
	}
	snapAll, _ := env.c.dagSnapshot(url.Values{"board": {"B"}})
	for _, n := range snapAll.Nodes {
		if n.ID == idCanc && n.AlignReady {
			t.Fatalf("cancelled solo_verified item must have AlignReady=false in open=false snapshot")
		}
	}
	_ = idBlk2

	// 4. VerifiedAt refreshed on eject -> re-verify single PATCH with advancing clock, preserved when head unchanged.
	idVer := env.mustEnqueue("r2-ver", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-ver", "VerifyClock", "a"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	env.c.mu.Lock()
	t1 := *env.c.items[idVer].SoloEvidence.VerifiedAt
	env.c.mu.Unlock()
	// Eject to review_loop, advance clock by 10m, re-verify with new head_sha in single PATCH.
	revStage := queueStageReviewLoop
	if _, st, err := env.c.patch(idVer, queuePatchRequest{Stage: &revStage}); err != nil || st != http.StatusOK {
		t.Fatalf("eject patch failed: st=%d err=%v", st, err)
	}
	env.advance(10 * time.Minute)
	soloStage := queueStageSoloVerified
	if _, st, err := env.c.patch(idVer, queuePatchRequest{
		Stage:        &soloStage,
		SoloEvidence: json.RawMessage(`{"head_sha":"33333333"}`),
	}); err != nil || st != http.StatusOK {
		t.Fatalf("re-verify patch failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	t2 := *env.c.items[idVer].SoloEvidence.VerifiedAt
	env.c.mu.Unlock()
	if !t2.After(t1) {
		t.Fatalf("expected VerifiedAt to refresh on new head_sha (%v -> %v)", t1, t2)
	}
	// Advance clock again and update only review_url (head_sha unchanged) -> VerifiedAt stays t2.
	env.advance(5 * time.Minute)
	if _, st, err := env.c.patch(idVer, queuePatchRequest{
		SoloEvidence: json.RawMessage(`{"review_url":"https://github.com/goodputai/test/pull/99#issuecomment-2"}`),
	}); err != nil || st != http.StatusOK {
		t.Fatalf("metadata patch failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	t3 := *env.c.items[idVer].SoloEvidence.VerifiedAt
	env.c.mu.Unlock()
	if !t3.Equal(t2) {
		t.Fatalf("expected VerifiedAt preserved when head_sha unchanged (%v vs %v)", t3, t2)
	}

	// 5. HardDep completion emits Align 就绪 wake when downstream is already solo_verified with LinearOrder satisfied.
	idHD := env.mustEnqueue("r2-hd", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-hd", "HardDepPred", "a"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	idLin := env.mustEnqueue("r2-lin", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-hd", "LinPred", "a"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "cccc3333")
	})
	idDown := env.mustEnqueue("r2-down", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-hd", "DownSolo", "b"
		r.Stage = queueStageSoloVerified
		r.WaitsOn = &queueWaits{IDs: []string{idHD}}
		r.LinearOrder = []string{idLin}
		r.SoloEvidence = fullSoloEvidence("cccc3333", "dddd4444")
	})
	if _, st, err := env.c.patch(idHD, queuePatchRequest{State: queueStatusDone, Reason: "hard dep completed"}); err != nil || st != http.StatusOK {
		t.Fatalf("mark hard dep done failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundHardAlignWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, idDown) && strings.Contains(it.Prompt, "【Align 就绪】") {
			foundHardAlignWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundHardAlignWake {
		t.Fatalf("expected 【Align 就绪】 wake when HardDep completed for solo_verified downstream")
	}

	// 6. queueAppendTakeover: rejects LinearOrder dependency / aligned downstream, and emits Train Ready wake when removing blocker.
	idTkBlk := env.mustEnqueue("r2-tk-blk", func(r *queueEnqueueRequest) {
		r.Prompt = "blocker"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-tk", "TkBlocker", "c"
		r.Stage, r.TrainID = queueStageImpl, "T-tk"
	})
	idTkA := env.mustEnqueue("r2-tk-a", func(r *queueEnqueueRequest) {
		r.Prompt = "work A"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-tk", "TkA", "a"
		r.Stage, r.TrainID = queueStageSoloVerified, "T-tk"
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idTkB := env.mustEnqueue("r2-tk-b", func(r *queueEnqueueRequest) {
		r.Prompt = "work B"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-tk", "TkB", "b"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-tk", []string{idTkA}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	idTkRepl := env.mustEnqueue("r2-tk-repl", func(r *queueEnqueueRequest) {
		r.Prompt = "replacement"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("DH"), "L-tk", "TkRepl", "c"
	})
	env.c.mu.Lock()
	nowTk := env.c.now()
	env.c.items[idTkA].Status = queueStatusRunning
	env.c.items[idTkA].DispatchedAt = &nowTk
	env.c.items[idTkA].Attempt = "tk-att-a"
	env.c.items[idTkA].TurnID = "tk-turn-a"
	env.c.items[idTkBlk].Status = queueStatusRunning
	env.c.items[idTkBlk].DispatchedAt = &nowTk
	env.c.items[idTkBlk].Attempt = "tk-att-blk"
	env.c.items[idTkBlk].TurnID = "tk-turn-blk"
	env.c.mu.Unlock()
	// Takeover idTkA with idTkB (which has LinearOrder on idTkA) must fail!
	if _, st, err := env.c.appendOrder(context.Background(), idTkA, queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key:          "r2-tk-circ",
		Kind:         queueAppendTakeover,
		SupersededBy: idTkB,
		Prompt:       "circular takeover",
		Source:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey},
	}}); err == nil || st != http.StatusConflict {
		t.Fatalf("expected 409 rejecting takeover by LinearOrder dependent, got st=%d err=%v", st, err)
	}
	// Takeover idTkBlk with idTkRepl removes the impl blocker from T-tk and MUST emit Train Ready wake!
	if _, st, err := env.c.appendOrder(context.Background(), idTkBlk, queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key:          "r2-tk-ok",
		Kind:         queueAppendTakeover,
		SupersededBy: idTkRepl,
		Prompt:       "takeover blocker",
		Source:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey},
	}}); err != nil || st != http.StatusOK {
		t.Fatalf("takeover blocker failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundTkTrainWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜T-tk") {
			foundTkTrainWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundTkTrainWake {
		t.Fatalf("expected 【Train Ready】 wake after queueAppendTakeover removed blocking train node")
	}

	// 7. Board-wide dagPrecheck: interleaved same-repo chains (A1->A2, B1->B2) + cross-repo (X1(r1)->Y1(r2)->X2(r1))
	// AND read-only merge-tree leaves target .git/objects completely untouched!
	repo1 := initTestGitRepo(t)
	if err := os.WriteFile(filepath.Join(repo1, "shared.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitMust(t, repo1, "add", "shared.txt")
	gitMust(t, repo1, "commit", "-m", "base")
	base1 := gitOut(t, repo1, "rev-parse", "HEAD")

	// Chain A: A1 and A2 conflict on shared.txt!
	gitMust(t, repo1, "checkout", "-b", "feat/a1", base1)
	if err := os.WriteFile(filepath.Join(repo1, "shared.txt"), []byte("A1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitMust(t, repo1, "commit", "-am", "a1")
	shaA1 := gitOut(t, repo1, "rev-parse", "HEAD")

	gitMust(t, repo1, "checkout", "-b", "feat/a2", base1)
	if err := os.WriteFile(filepath.Join(repo1, "shared.txt"), []byte("A2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitMust(t, repo1, "commit", "-am", "a2")
	shaA2 := gitOut(t, repo1, "rev-parse", "HEAD")

	// Chain B (interleaved seq between A1 and A2!): B1 and B2 clean on separate file
	gitMust(t, repo1, "checkout", "-b", "feat/b1", base1)
	if err := os.WriteFile(filepath.Join(repo1, "b.txt"), []byte("B1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitMust(t, repo1, "add", "b.txt")
	gitMust(t, repo1, "commit", "-m", "b1")
	shaB1 := gitOut(t, repo1, "rev-parse", "HEAD")

	gitMust(t, repo1, "checkout", "-b", "feat/b2", shaB1)
	if err := os.WriteFile(filepath.Join(repo1, "b2.txt"), []byte("B2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitMust(t, repo1, "add", "b2.txt")
	gitMust(t, repo1, "commit", "-m", "b2")
	shaB2 := gitOut(t, repo1, "rev-parse", "HEAD")

	// Interleave creation order: A1 -> B1 -> A2 -> B2 on isolated envBW board "A"
	envBW := newQCEnv(t, t.TempDir())
	bwA1 := envBW.mustEnqueue("bw-a1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "LA", "A1", "a"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(base1, shaA1)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat/a1", BaseSHA: base1, HeadSHA: shaA1}
	})
	bwB1 := envBW.mustEnqueue("bw-b1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "LB", "B1", "b"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(base1, shaB1)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat/b1", BaseSHA: base1, HeadSHA: shaB1}
	})
	bwA2 := envBW.mustEnqueue("bw-a2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "LA", "A2", "a"
		r.Stage, r.LinearOrder = queueStageSoloVerified, []string{bwA1}
		r.SoloEvidence = fullSoloEvidence(base1, shaA2)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat/a2", BaseSHA: base1, HeadSHA: shaA2}
	})
	_ = envBW.mustEnqueue("bw-b2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "LB", "B2", "b"
		r.Stage, r.LinearOrder = queueStageSoloVerified, []string{bwB1}
		r.SoloEvidence = fullSoloEvidence(shaB1, shaB2)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "feat/b1", HeadBranch: "feat/b2", BaseSHA: shaB1, HeadSHA: shaB2}
	})

	envBW.c.mu.Lock()
	envBW.c.allowedRepoRoots = []string{repo1}
	envBW.c.mu.Unlock()
	objBefore := countGitObjects(t, repo1)
	repBW, st, err := envBW.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		Board:    "A",
		RepoDirs: map[string]string{"goodputai/r1": repo1},
	})
	objAfter := countGitObjects(t, repo1)
	if err != nil || st != http.StatusOK || repBW.OK || !hasFinding(repBW, "ERR_MERGE_CONFLICT") {
		t.Fatalf("board-wide precheck must detect ERR_MERGE_CONFLICT on interleaved chain A1->A2, got st=%d err=%v rep=%+v", st, err, repBW)
	}
	if objBefore != objAfter {
		t.Fatalf("merge-tree mutated target repo .git/objects (%d -> %d)", objBefore, objAfter)
	}
	_ = bwA2
}

func TestQueueDAGRound3Fixes(t *testing.T) {
	env := newQCEnv(t, t.TempDir())

	// 1. Solo-Verified gate revert clears DispatchedAt/StartedAt/ExecutionStartedAt,
	// does NOT wedge subsequent PATCH state=进行中 -> 完成, and uses distinct :solo_gate:
	// wake key so final completion wake is still emitted.
	idGate := env.mustEnqueue("r3-gate", func(r *queueEnqueueRequest) {
		r.Prompt = "implement feature"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.WakeSourceOnFinish = true
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-gate", "GateTask", "u"
		r.Stage = queueStageImpl
	})
	now := env.c.now()
	env.c.mu.Lock()
	itGate := env.c.items[idGate]
	itGate.Status = queueStatusRunning
	itGate.Attempt = "1"
	itGate.TurnID = "t-gate-1"
	itGate.DispatchedAt = &now
	itGate.StartedAt = &now
	itGate.ExecutionStartedAt = &now
	env.c.mu.Unlock()

	if st, err := env.c.report(idGate, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-gate-1", Status: queueReportDone, FirstLine: "impl done", Tail: "impl done",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	afterGate := env.c.items[idGate].clone()
	gateWakes := 0
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.IdempotencyKey, idGate) && strings.Contains(it.IdempotencyKey, ":solo_gate:") {
			gateWakes++
		}
	}
	env.c.mu.Unlock()
	if afterGate.DispatchedAt != nil || afterGate.StartedAt != nil || afterGate.ExecutionStartedAt != nil {
		t.Fatalf("solo_verified gate revert must clear DispatchedAt/StartedAt/ExecutionStartedAt, got %+v", afterGate)
	}
	if gateWakes != 1 {
		t.Fatalf("expected 1 :solo_gate: wake, got %d", gateWakes)
	}
	// Transitioning to 进行中 and then 完成 with solo_verified evidence must NOT be wedged (409)
	// and must emit a distinct completion wake cb:<id>:r<rev> (Attempt is scrubbed on manual PATCH).
	if _, st, err := env.c.patch(idGate, queuePatchRequest{State: queueStatusRunning}); err != nil || st != http.StatusOK {
		t.Fatalf("PATCH to 进行中 after gate revert failed: st=%d err=%v", st, err)
	}
	sv := queueStageSoloVerified
	doneGate, st, err := env.c.patch(idGate, queuePatchRequest{
		Stage:        &sv,
		SoloEvidence: json.RawMessage(`{"base_sha":"aaaa1111","head_sha":"bbbb2222","review_url":"https://github.com/goodputai/x/pull/1#r1","ppu_run_id":"run-1"}`),
		State:        queueStatusDone,
		Reason:       "solo_verified complete",
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("PATCH to 完成 after gate revert must not wedge: st=%d err=%v", st, err)
	}
	wantGateKey := fmt.Sprintf("cb:%s:r%d", idGate, doneGate.Revision)
	env.c.mu.Lock()
	hasFinalWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && it.IdempotencyKey == wantGateKey {
			hasFinalWake = true
		}
	}
	env.c.mu.Unlock()
	if !hasFinalWake {
		t.Fatalf("final completion wake %s was shadowed by solo_gate wake", wantGateKey)
	}

	// 1b. stepLimited with unread appends preserves Executor on RetryHeld even for DAG items.
	idStep := env.mustEnqueue("r3-step", func(r *queueEnqueueRequest) {
		r.Prompt = "long turn"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-step", "StepTask", "u"
		r.Stage = queueStageImpl
	})
	env.c.mu.Lock()
	itStep := env.c.items[idStep]
	itStep.Status = queueStatusRunning
	itStep.Attempt = "1"
	itStep.TurnID = "t-step-1"
	itStep.DispatchedAt = &now
	itStep.Steers = []queueSteerRecord{{queueSteerRequest: queueSteerRequest{Kind: queueAppendSupplement, Prompt: "more"}, Number: 1}}
	env.c.mu.Unlock()
	if st, err := env.c.report(idStep, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-step-1", Status: queueReportDone, Reason: queueReasonToolStepLimit, FirstLine: "stopped", Tail: "stopped",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("stepLimited receipt failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	afterStep := env.c.items[idStep].clone()
	env.c.mu.Unlock()
	if !afterStep.RetryHeld || afterStep.Executor == nil {
		t.Fatalf("stepLimited DAG item must remain RetryHeld with Executor attached, got retryHeld=%v exec=%+v", afterStep.RetryHeld, afterStep.Executor)
	}

	// 2. restoreSuperseded validates LinearOrder/StageOrder (rejects violated stage order)
	// and emits Train Ready wake when restoring a valid solo_verified train member.
	idRestPred := env.mustEnqueue("r3-rest-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rest", "RestPred", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idRestChild := env.mustEnqueue("r3-rest-child", func(r *queueEnqueueRequest) {
		r.Prompt = "child"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rest", "RestChild", "u"
		r.Stage = queueStageAligned
		r.LinearOrder = []string{idRestPred}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	// Simulate supersession of idRestChild, then regress idRestPred to impl.
	env.c.mu.Lock()
	env.c.items[idRestChild].Status = queueStatusCancelled
	env.c.items[idRestChild].SupersededBy = "q_other"
	env.c.mu.Unlock()
	implStage := queueStageImpl
	if _, st, err := env.c.patch(idRestPred, queuePatchRequest{Stage: &implStage}); err != nil || st != http.StatusOK {
		t.Fatalf("regress pred to impl failed: st=%d err=%v", st, err)
	}
	if st, err := env.c.restoreSuperseded(idRestChild, queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}, "undo"); err == nil || st != http.StatusConflict {
		t.Fatalf("restoreSuperseded must reject aligned child whose pred regressed to impl, got st=%d err=%v", st, err)
	}
	// Now test valid restore emitting Train Ready wake.
	idRtA := env.mustEnqueue("r3-rt-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rt", "RtA", "u"
		r.Stage, r.TrainID = queueStageSoloVerified, "T-restore"
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idRtB := env.mustEnqueue("r3-rt-b", func(r *queueEnqueueRequest) {
		r.Prompt = "rt b"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rt", "RtB", "u"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-restore", []string{idRtA}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	// Replace existing wake key simulation: start idRtB as superseded with a fresh head SHA so WakeKey is brand new.
	env.c.mu.Lock()
	env.c.items[idRtB].Status = queueStatusCancelled
	env.c.items[idRtB].SupersededBy = "q_tmp"
	env.c.items[idRtB].SoloEvidence.HeadSHA = "99998888"
	env.c.mu.Unlock()
	if st, err := env.c.restoreSuperseded(idRtB, queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}, "re-enable"); err != nil || st != http.StatusOK {
		t.Fatalf("valid restoreSuperseded failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundRestoreTrainWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜T-restore") && strings.Contains(it.Prompt, "99998888") {
			foundRestoreTrainWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundRestoreTrainWake {
		t.Fatalf("restoreSuperseded must emit Train Ready wake for T-restore")
	}

	// 3. Blocked aligned predecessor must NOT satisfy downstream LinearOrder.
	idBlkPred := env.mustEnqueue("r3-blk-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkPred", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	env.c.mu.Lock()
	env.c.items[idBlkPred].Status = queueStatusDone
	env.c.items[idBlkPred].Result = queueResultBlocked
	env.c.mu.Unlock()
	idBlkDown := env.mustEnqueue("r3-blk-down", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkDown", "u"
		r.Stage = queueStageSoloVerified
		r.LinearOrder = []string{idBlkPred}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	alStage := queueStageAligned
	if _, st, err := env.c.patch(idBlkDown, queuePatchRequest{Stage: &alStage}); err == nil || st != http.StatusBadRequest {
		t.Fatalf("blocked aligned predecessor must block downstream aligned transition, got st=%d err=%v", st, err)
	}
	snapBlk, err := env.c.dagSnapshot(url.Values{"board": {"A"}, "line": {"L-blk"}})
	if err != nil {
		t.Fatalf("dagSnapshot failed: %v", err)
	}
	for _, n := range snapBlk.Nodes {
		if n.ID == idBlkDown && n.AlignReady {
			t.Fatalf("blocked aligned predecessor must not mark downstream AlignReady=true")
		}
	}

	// 4. Scoped computeTrains (?line=...) must NOT slice cross-line explicit trains.
	idXL1 := env.mustEnqueue("r3-xl-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ext", "XL1", "u"
		r.Stage, r.TrainID = queueStageImpl, "T-crossline"
	})
	idXL2 := env.mustEnqueue("r3-xl-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-dynamo", "XL2", "u"
		r.Stage, r.TrainID = queueStageSoloVerified, "T-crossline"
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idXL3 := env.mustEnqueue("r3-xl-3", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-dynamo", "XL3", "u"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-crossline", []string{idXL2}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	dynTrains, err := env.c.trainSnapshots(url.Values{"board": {"A"}, "line": {"L-dynamo"}})
	if err != nil {
		t.Fatalf("trainSnapshots failed: %v", err)
	}
	foundXL := false
	for _, tr := range dynTrains {
		if tr.TrainID == "T-crossline" {
			foundXL = true
			if tr.Ready || len(tr.Nodes) != 3 {
				t.Fatalf("scoped trainsSnapshot sliced cross-line train T-crossline: ready=%v nodes=%v", tr.Ready, tr.Nodes)
			}
		}
	}
	if !foundXL {
		t.Fatalf("expected T-crossline in L-dynamo trainsSnapshot")
	}
	_ = idXL1
	_ = idXL3

	// 5a. External LinearOrder predecessor reaching aligned triggers Train Ready for downstream train.
	idExtPred := env.mustEnqueue("r3-ext-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-extp", "ExtPred", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("aaaa0000", "aaaa1111")
	})
	idExtA := env.mustEnqueue("r3-ext-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-extp", "ExtA", "u"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-extpred", []string{idExtPred}
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	_ = env.mustEnqueue("r3-ext-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-extp", "ExtB", "u"
		r.Stage, r.TrainID, r.LinearOrder = queueStageSoloVerified, "T-extpred", []string{idExtA}
		r.SoloEvidence = fullSoloEvidence("bbbb2222", "cccc3333")
	})
	if _, st, err := env.c.patch(idExtPred, queuePatchRequest{Stage: &alStage}); err != nil || st != http.StatusOK {
		t.Fatalf("patch ext pred to aligned failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundExtTrainWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜T-extpred") {
			foundExtTrainWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundExtTrainWake {
		t.Fatalf("expected Train Ready wake for T-extpred when external predecessor reached aligned")
	}

	// 5b. Clearing WaitsOn.Text triggers Self-Align Ready wake.
	idTxtPred := env.mustEnqueue("r3-txt-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-txt", "TxtPred", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idTxtChild := env.mustEnqueue("r3-txt-child", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-txt", "TxtChild", "u"
		r.Stage = queueStageImpl
		r.LinearOrder = []string{idTxtPred}
	})
	env.c.mu.Lock()
	env.c.items[idTxtChild].WaitsOn = &queueWaits{Text: "waiting for PPU machine"}
	env.c.mu.Unlock()
	if _, st, err := env.c.patch(idTxtChild, queuePatchRequest{
		Stage:        &sv,
		SoloEvidence: json.RawMessage(`{"base_sha":"22222222","head_sha":"33333333","review_url":"https://github.com/goodputai/x/pull/1#r1","ppu_run_id":"run-1"}`),
	}); err != nil || st != http.StatusOK {
		t.Fatalf("advance idTxtChild to solo_verified failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.IdempotencyKey, idTxtChild+":align_ready:self:") {
			t.Fatalf("Self-Align Ready wake must NOT fire while WaitsOn.Text is non-empty")
		}
	}
	env.c.mu.Unlock()
	if _, st, err := env.c.patch(idTxtChild, queuePatchRequest{WaitsOn: json.RawMessage(`""`)}); err != nil || st != http.StatusOK {
		t.Fatalf("clearing WaitsOn.Text failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundTxtAlignWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.IdempotencyKey, idTxtChild+":align_ready:self:") {
			foundTxtAlignWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundTxtAlignWake {
		t.Fatalf("clearing WaitsOn.Text must emit Self-Align Ready wake for %s", idTxtChild)
	}

	// 5c. Implicit auto-train fork dissolution triggers Train Ready for auto:A.
	idFkA := env.mustEnqueue("r3-fk-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fk", "FkA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	_ = env.mustEnqueue("r3-fk-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fk", "FkB", "u"
		r.Stage, r.LinearOrder = queueStageSoloVerified, []string{idFkA}
		r.SoloEvidence = fullSoloEvidence("22222222", "33333333")
	})
	idFkD := env.mustEnqueue("r3-fk-d", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fk", "FkD", "u"
		r.Stage, r.LinearOrder = queueStageSoloVerified, []string{idFkA}
		r.SoloEvidence = fullSoloEvidence("22222222", "44444444")
	})
	// Now regress FkD to review_loop -> resolves fork so auto:FkA = [FkA, FkB] becomes Ready!
	// Clear prior wake for auto:FkA (if it fired when FkB was enqueued before FkD) by checking with a fresh head SHA on FkB?
	// Even cleaner: enqueue FkD BEFORE FkB, or update FkB head? Wait: FkD was enqueued after FkB, so auto:FkA already fired once before FkD existed;
	// update FkA's SoloEvidence.HeadSHA while forked so the new WakeKey has NOT been emitted yet!
	if _, st, err := env.c.patch(idFkA, queuePatchRequest{SoloEvidence: json.RawMessage(`{"head_sha":"22229999"}`)}); err != nil || st != http.StatusOK {
		t.Fatalf("update FkA head failed: st=%d err=%v", st, err)
	}
	rlStage := queueStageReviewLoop
	if _, st, err := env.c.patch(idFkD, queuePatchRequest{Stage: &rlStage}); err != nil || st != http.StatusOK {
		t.Fatalf("regress FkD to review_loop failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundForkWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜auto:"+idFkA) && strings.Contains(it.Prompt, "22229999") {
			foundForkWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundForkWake {
		t.Fatalf("fork dissolution must emit Train Ready wake for auto:%s", idFkA)
	}

	// 6. Cancelling a LinearOrder predecessor notifies Status==done unmerged (solo_verified) downstream.
	idCanPred := env.mustEnqueue("r3-can-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "CanPred", "u"
		r.Stage = queueStageImpl
	})
	idCanDown := env.mustEnqueue("r3-can-down", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "CanDown", "u"
		r.Stage, r.LinearOrder = queueStageSoloVerified, []string{idCanPred}
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	if _, st, err := env.c.patch(idCanDown, queuePatchRequest{State: queueStatusDone, Reason: "solo done"}); err != nil || st != http.StatusOK {
		t.Fatalf("mark CanDown done at solo_verified failed: st=%d err=%v", st, err)
	}
	if _, st, err := env.c.cancel(idCanPred, "dropped"); err != nil || st != http.StatusOK {
		t.Fatalf("cancel CanPred failed: st=%d err=%v", st, err)
	}
	env.c.mu.Lock()
	foundDoneLinearCancelWake := false
	for _, it := range env.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+idCanDown+":linear-order-cancelled:"+idCanPred+":r") {
			foundDoneLinearCancelWake = true
		}
	}
	env.c.mu.Unlock()
	if !foundDoneLinearCancelWake {
		t.Fatalf("cancelling predecessor must notify Status==done unmerged downstream %s", idCanDown)
	}

	// 7. dagPrecheck: fail-closed 403 before path stat, WARN_GH_PR_UNSET, and ERR_PR_HEAD_BRANCH_MISMATCH.
	envGH := newQCEnv(t, t.TempDir())
	idNoPR := envGH.mustEnqueue("r3-nopr", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-gh", "NoPR", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
	})
	idBadBr := envGH.mustEnqueue("r3-badbr", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-gh", "BadBr", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "22222222")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", PRNumber: 77, BaseBranch: "main", HeadBranch: "feat/expected"}
	})
	// Non-existent path with empty allowed_repo_roots must still return 403 (not 400 path-existence oracle).
	if _, st, err := envGH.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{idNoPR},
		RepoDir: "/definitely/does/not/exist/path-oracle-check",
	}); err == nil || st != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden before path stat when allowed_repo_roots empty, got st=%d err=%v", st, err)
	}
	envGH.c.mu.Lock()
	envGH.c.ghPRFetcher = func(ctx context.Context, repo string, pr int) (queueGHPRInfo, error) {
		return queueGHPRInfo{
			State:       "OPEN",
			BaseRefName: "main",
			HeadRefName: "feat/actual-other",
			HeadRefOid:  "22222222",
			Mergeable:   "MERGEABLE",
			StatusCheckRollup: []queueGHStatusCheck{
				{Context: "ci/public-worker/unit", State: "SUCCESS"},
			},
		}, nil
	}
	envGH.c.mu.Unlock()
	repGH, st, err := envGH.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{idNoPR, idBadBr},
		CheckGH: true,
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("gh precheck failed: st=%d err=%v", st, err)
	}
	if !hasFinding(repGH, "WARN_GH_PR_UNSET") || !hasFinding(repGH, "ERR_PR_HEAD_BRANCH_MISMATCH") {
		t.Fatalf("expected WARN_GH_PR_UNSET and ERR_PR_HEAD_BRANCH_MISMATCH, got %+v", repGH.Findings)
	}
	for _, f := range repGH.Findings {
		if f.Code == "WARN_GH_PR_UNSET" && f.Severity != "warning" {
			t.Fatalf("WARN_GH_PR_UNSET must use severity \"warning\", got %q", f.Severity)
		}
	}
}

func TestQueueDAGRound4Fixes(t *testing.T) {
	// 1. validateQueueRepoDir must not leak host path existence or file-vs-dir outside allowed_repo_roots.
	allowedRoot := t.TempDir()
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkToOutsideFile := filepath.Join(allowedRoot, "link-file")
	if err := os.Symlink(outsideFile, symlinkToOutsideFile); err != nil {
		t.Fatal(err)
	}
	danglingOutside := filepath.Join(allowedRoot, "link-dangling")
	if err := os.Symlink(filepath.Join(outsideDir, "does-not-exist"), danglingOutside); err != nil {
		t.Fatal(err)
	}
	for _, probe := range []string{
		outsideDir,
		outsideFile,
		filepath.Join(outsideDir, "nonexistent-path"),
		filepath.Join(allowedRoot, "..", filepath.Base(outsideDir)),
		symlinkToOutsideFile,
		danglingOutside,
	} {
		if _, st, err := validateQueueRepoDir(probe, []string{allowedRoot}); err == nil || st != http.StatusForbidden {
			t.Fatalf("probe %q must return 403 Forbidden (no filesystem oracle), got st=%d err=%v", probe, st, err)
		}
	}
	// Non-existent path strictly inside allowedRoot legitimately returns 400.
	if _, st, err := validateQueueRepoDir(filepath.Join(allowedRoot, "missing-subdir"), []string{allowedRoot}); err == nil || st != http.StatusBadRequest {
		t.Fatalf("missing subdir inside allowedRoot expected 400, got st=%d err=%v", st, err)
	}
	// Invalid/whitespace-only allowed_repo_roots returns 403 before touching dir.
	if _, st, err := validateQueueRepoDir(outsideFile, []string{"  ", filepath.Join(outsideDir, "no-such-root")}); err == nil || st != http.StatusForbidden {
		t.Fatalf("unusable allowed_repo_roots expected 403, got st=%d err=%v", st, err)
	}

	// 2. Scoped computeTrains must compute implicit trains over the full graph before applying scope:
	// (a) cross-line fork must NOT fabricate a ready implicit train under ?line=L1;
	// (b) cross-line linear chain must NOT be truncated/dropped under ?line=L1.
	envScope := newQCEnv(t, t.TempDir())
	fA := envScope.mustEnqueue("r4-fork-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "ForkA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaaaaaa")
	})
	_ = envScope.mustEnqueue("r4-fork-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "ForkB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("22222222", "bbbbbbbb")
		r.LinearOrder = []string{fA}
	})
	_ = envScope.mustEnqueue("r4-fork-c", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "ForkC", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("33333333", "cccccccc")
		r.LinearOrder = []string{fA}
	})
	cX := envScope.mustEnqueue("r4-chain-x", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L2", "ChainX", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("44444444", "dddddddd")
	})
	cY := envScope.mustEnqueue("r4-chain-y", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "ChainY", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("55555555", "eeeeeeee")
		r.LinearOrder = []string{cX}
	})
	cZ := envScope.mustEnqueue("r4-chain-z", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L1", "ChainZ", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("66666666", "ffffffff")
		r.LinearOrder = []string{cY}
	})
	scopedTrains, err := envScope.c.trainSnapshots(url.Values{"board": {"A"}, "line": {"L1"}})
	if err != nil {
		t.Fatalf("trainSnapshots failed: %v", err)
	}
	if len(scopedTrains) != 1 || scopedTrains[0].TrainID != "auto:"+cX ||
		strings.Join(scopedTrains[0].Nodes, ",") != strings.Join([]string{cX, cY, cZ}, ",") {
		t.Fatalf("expected only full cross-line chain auto:%s=[%s,%s,%s] (no fabricated fork train), got %+v", cX, cX, cY, cZ, scopedTrains)
	}

	// 3. doneItem preserves structural HardDep (WaitsOn.IDs) on DAG items so DAG edges and
	// topoSortIDs train ordering remain accurate after turn completion at solo_verified.
	envHD := newQCEnv(t, t.TempDir())
	idB := envHD.mustEnqueue("r4-hd-b", func(r *queueEnqueueRequest) {
		r.Prompt = "task B"
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-hd", "TaskB", "u"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-hd"
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb1111")
	})
	idA := envHD.mustEnqueue("r4-hd-a", func(r *queueEnqueueRequest) {
		r.Prompt = "task A"
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-hd", "TaskA", "u"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-hd"
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
	})
	if _, st, err := envHD.c.patch(idB, queuePatchRequest{WaitsOn: json.RawMessage(`["` + idA + `"]`)}); err != nil || st != http.StatusOK {
		t.Fatalf("patch waits_on on B failed: st=%d err=%v", st, err)
	}
	if _, st, err := envHD.c.patch(idA, queuePatchRequest{State: queueStatusDone, Reason: "A done"}); err != nil || st != http.StatusOK {
		t.Fatalf("patch A done failed: st=%d err=%v", st, err)
	}
	nowHD := envHD.c.now()
	envHD.c.mu.Lock()
	itB := envHD.c.items[idB]
	itB.Status = queueStatusRunning
	itB.Attempt = "1"
	itB.TurnID = "t-b-1"
	itB.DispatchedAt = &nowHD
	envHD.c.mu.Unlock()
	if st, err := envHD.c.report(idB, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-b-1", Status: queueReportDone, FirstLine: "B done", Tail: "B done",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report B finished failed: st=%d err=%v", st, err)
	}
	envHD.c.mu.Lock()
	bAfter := envHD.c.items[idB].clone()
	envHD.c.mu.Unlock()
	if bAfter.Status != queueStatusDone || len(bAfter.WaitsOn.dependencies()) != 1 || bAfter.WaitsOn.dependencies()[0] != idA {
		t.Fatalf("doneItem wiped structural WaitsOn.IDs on DAG item: status=%q waits=%+v", bAfter.Status, bAfter.WaitsOn)
	}
	hdTrains, err := envHD.c.trainSnapshots(url.Values{"board": {"A"}})
	if err != nil || len(hdTrains) != 1 || strings.Join(hdTrains[0].Nodes, ",") != idA+","+idB {
		t.Fatalf("train T-hd must keep HardDep order [%s,%s], got %+v err=%v", idA, idB, hdTrains, err)
	}

	// 4. 【阻塞】 turn reply on a running aligned item must not corrupt aligned invariants or
	// wedge cancelling a downstream aligned item.
	envBlk := newQCEnv(t, t.TempDir())
	blkA := envBlk.mustEnqueue("r4-blk-a", func(r *queueEnqueueRequest) {
		r.Prompt = "run A"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa2222")
	})
	blkB := envBlk.mustEnqueue("r4-blk-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkB", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("aaaa2222", "bbbb2222")
		r.LinearOrder = []string{blkA}
	})
	nowBlk := envBlk.c.now()
	envBlk.c.mu.Lock()
	envBlk.c.items[blkA].Status = queueStatusRunning
	envBlk.c.items[blkA].Attempt = "1"
	envBlk.c.items[blkA].TurnID = "t-blk-1"
	envBlk.c.items[blkA].DispatchedAt = &nowBlk
	envBlk.c.mu.Unlock()
	if st, err := envBlk.c.report(blkA, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-blk-1", Status: queueReportDone, FirstLine: "【阻塞】GPU OOM", Tail: "【阻塞】GPU OOM",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked on aligned A failed: st=%d err=%v", st, err)
	}
	envBlk.c.mu.Lock()
	blkAAfter := envBlk.c.items[blkA].clone()
	envBlk.c.mu.Unlock()
	if blkAAfter.Status != queueStatusQueued || blkAAfter.Result != "" || !blkAAfter.RetryHeld ||
		!strings.Contains(blkAAfter.LastError, "GPU OOM") || blkAAfter.Stage != queueStageAligned {
		t.Fatalf("aligned item blocked reply corrupted state: %+v", blkAAfter)
	}
	if _, st, err := envBlk.c.patch(blkB, queuePatchRequest{State: queueStatusCancelled, Reason: "cancel downstream"}); err != nil || st != http.StatusOK {
		t.Fatalf("cancelling downstream aligned B must succeed, got st=%d err=%v", st, err)
	}

	// 5. restoreSuperseded rejects restoring an item whose HardDep (WaitsOn) was cancelled.
	envRest := newQCEnv(t, t.TempDir())
	depA := envRest.mustEnqueue("r4-rest-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rest", "DepA", "u"
		r.Stage = queueStageImpl
	})
	depB := envRest.mustEnqueue("r4-rest-b", func(r *queueEnqueueRequest) {
		r.Prompt = "do B"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rest", "DepB", "u"
		r.Stage = queueStageImpl
		r.WaitsOn = &queueWaits{IDs: []string{depA}}
	})
	envRest.c.mu.Lock()
	envRest.c.items[depB].Status = queueStatusCancelled
	envRest.c.items[depB].SupersededBy = "rep-1"
	envRest.c.mu.Unlock()
	if _, st, err := envRest.c.patch(depA, queuePatchRequest{State: queueStatusCancelled, Reason: "drop A"}); err != nil || st != http.StatusOK {
		t.Fatalf("cancel A failed: st=%d err=%v", st, err)
	}
	if st, err := envRest.c.restoreSuperseded(depB, queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}, "rollback"); err == nil || st != http.StatusConflict {
		t.Fatalf("restoreSuperseded must reject cancelled HardDep with 409, got st=%d err=%v", st, err)
	}

	// 6. align_ready wake fires again after Eject + new HeadSHA + re-solo_verified.
	envAlign := newQCEnv(t, t.TempDir())
	alA := envAlign.mustEnqueue("r4-al-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-al", "AlA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa3333")
	})
	alB := envAlign.mustEnqueue("r4-al-b", func(r *queueEnqueueRequest) {
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-al", "AlB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb3333")
		r.LinearOrder = []string{alA}
	})
	countAlignWakes := func() int {
		envAlign.c.mu.Lock()
		defer envAlign.c.mu.Unlock()
		n := 0
		for _, it := range envAlign.c.items {
			if it.Kind == queueKindCompletion && strings.Contains(it.IdempotencyKey, ":align_ready:") && strings.Contains(it.Prompt, alB) {
				n++
			}
		}
		return n
	}
	if n := countAlignWakes(); n != 1 {
		t.Fatalf("expected 1 initial align_ready wake, got %d", n)
	}
	rl := queueStageReviewLoop
	if _, st, err := envAlign.c.patch(alB, queuePatchRequest{Stage: &rl, Reason: "eject B"}); err != nil || st != http.StatusOK {
		t.Fatalf("eject B failed: st=%d err=%v", st, err)
	}
	sv := queueStageSoloVerified
	if _, st, err := envAlign.c.patch(alB, queuePatchRequest{
		Stage:        &sv,
		SoloEvidence: json.RawMessage(`{"base_sha":"11111111","head_sha":"bbbb4444","review_url":"https://github.com/goodputai/x/pull/2#r2","ppu_run_id":"run-2"}`),
	}); err != nil || st != http.StatusOK {
		t.Fatalf("re-verify B failed: st=%d err=%v", st, err)
	}
	if n := countAlignWakes(); n != 2 {
		t.Fatalf("expected 2nd align_ready wake after Eject + new HeadSHA, got %d", n)
	}

	// 7. Board-wide precheck must not skip cross-board unmerged same-repo predecessor,
	// and check_gh must emit ERR_PR_NOT_MERGED for stage=merged with OPEN PR.
	envXB := newQCEnv(t, t.TempDir())
	xbA1 := envXB.mustEnqueue("r4-xb-a1", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-xb", "A1", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat-a1"}
	})
	xbB1 := envXB.mustEnqueue("r4-xb-b1", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-xb", "B1", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb1111")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "feat-a1", HeadBranch: "feat-b1"}
		r.LinearOrder = []string{xbA1}
	})
	xbA2 := envXB.mustEnqueue("r4-xb-a2", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-xb", "A2", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("bbbb1111", "aaaa2222")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "feat-b1", HeadBranch: "feat-a2"}
		r.LinearOrder = []string{xbB1}
	})
	repXB, st, err := envXB.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{Board: "A"})
	if err != nil || st != http.StatusOK || !repXB.OK {
		t.Fatalf("board-wide precheck must compare A2 against cross-board B1 (not A1), got st=%d err=%v rep=%+v", st, err, repXB)
	}
	_ = xbA2

	xbMerged := envXB.mustEnqueue("r4-xb-merged", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-xb", "MergedItem", "u"
		r.Stage = queueStageMerged
		r.SoloEvidence = fullSoloEvidence("11111111", "99999999")
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", PRNumber: 88, BaseBranch: "main", HeadBranch: "feat-m"}
	})
	envXB.c.mu.Lock()
	envXB.c.ghPRFetcher = func(ctx context.Context, repo string, pr int) (queueGHPRInfo, error) {
		return queueGHPRInfo{
			State:       "OPEN",
			BaseRefName: "main",
			HeadRefName: "feat-m",
			HeadRefOid:  "99999999",
			Mergeable:   "MERGEABLE",
		}, nil
	}
	envXB.c.mu.Unlock()
	repM, st, err := envXB.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{xbMerged},
		CheckGH: true,
	})
	if err != nil || st != http.StatusOK || repM.OK || !hasFinding(repM, "ERR_PR_NOT_MERGED") {
		t.Fatalf("expected ERR_PR_NOT_MERGED for stage=merged with OPEN PR, got st=%d err=%v rep=%+v", st, err, repM)
	}
}

func TestQueueDAGRound5Fixes(t *testing.T) {
	mustJSON := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}
	hasFinding := func(r queueDAGPrecheckReport, code string) bool {
		for _, f := range r.Findings {
			if f.Code == code {
				return true
			}
		}
		return false
	}

	// 1. Done DAG items at solo_verified/aligned can regress to review_loop/solo_test/impl
	//    (reopening to queued with reason/evidence), guarded against aligned hard_dep downstreams,
	//    and blocked Done DAG items cannot use dagOnlyPatch.
	envReg := newQCEnv(t, t.TempDir())
	execTarget := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey}
	regA := envReg.mustEnqueue("r5-reg-a", func(r *queueEnqueueRequest) {
		r.Prompt = "do A"
		r.Executor = execTarget
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-reg", "RegA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.TrainID = "T-reg"
	})
	nowReg := envReg.c.now()
	envReg.c.mu.Lock()
	itRegA := envReg.c.items[regA]
	itRegA.Status = queueStatusRunning
	itRegA.Attempt = "1"
	itRegA.TurnID = "t-reg-1"
	itRegA.DispatchedAt = &nowReg
	envReg.c.mu.Unlock()
	if st, err := envReg.c.report(regA, "finished", queueTurnReport{Attempt: "1", TurnID: "t-reg-1", Status: queueReportDone, Tail: "done"}); err != nil || st != http.StatusOK {
		t.Fatalf("report finished regA: st=%d err=%v", st, err)
	}

	// Downstream hard_dep item at aligned must block reopening regA.
	regDown := envReg.mustEnqueue("r5-reg-down", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-reg", "RegDown", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb2222")
		r.WaitsOn = &queueWaits{IDs: []string{regA}}
	})
	// Missing reason -> 400.
	if _, st, err := envReg.c.patch(regA, mustJSON(t, map[string]any{
		"stage": queueStageReviewLoop,
	})); err == nil || st != http.StatusBadRequest {
		t.Fatalf("regressing done DAG item without reason must return 400, got st=%d err=%v", st, err)
	}
	// Downstream hard_dep at aligned -> 400.
	if _, st, err := envReg.c.patch(regA, mustJSON(t, map[string]any{
		"stage":    queueStageReviewLoop,
		"train_id": "",
		"reason":   "semantic conflict",
	})); err == nil || st != http.StatusBadRequest {
		t.Fatalf("regressing done DAG item with aligned hard_dep downstream must return 400, got st=%d err=%v", st, err)
	}
	// Regress regDown to solo_verified first, then regA can regress and reopen to queued!
	if _, st, err := envReg.c.patch(regDown, mustJSON(t, map[string]any{
		"stage": queueStageSoloVerified,
	})); err != nil || st != http.StatusOK {
		t.Fatalf("regress regDown to solo_verified: st=%d err=%v", st, err)
	}
	gotRegA, st, err := envReg.c.patch(regA, mustJSON(t, map[string]any{
		"stage":    queueStageReviewLoop,
		"train_id": "",
		"reason":   "semantic conflict",
	}))
	if err != nil || st != http.StatusOK {
		t.Fatalf("regress done DAG item regA to review_loop failed: st=%d err=%v", st, err)
	}
	if gotRegA.Status != queueStatusQueued || gotRegA.Stage != queueStageReviewLoop || gotRegA.TrainID != "" ||
		gotRegA.Result != "" || gotRegA.FinishedAt != nil || !gotRegA.RetryHeld {
		t.Fatalf("expected reopened queued item with RetryHeld=true, got %+v", gotRegA)
	}

	// Board card (Executor == nil) marked Done at solo_verified regresses via explicit state=待办 too.
	regCard := envReg.mustEnqueue("r5-reg-card", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-reg", "RegCard", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "cccc3333")
	})
	if _, st, err := envReg.c.patch(regCard, mustJSON(t, map[string]any{
		"state":  queueStatusDone,
		"reason": "verified",
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark regCard done: st=%d err=%v", st, err)
	}
	gotCard, st, err := envReg.c.patch(regCard, mustJSON(t, map[string]any{
		"state":  queueStatusQueued,
		"stage":  queueStageReviewLoop,
		"reason": "train eject",
	}))
	if err != nil || st != http.StatusOK {
		t.Fatalf("regress board card with state=待办 failed: st=%d err=%v", st, err)
	}
	if gotCard.Status != queueStatusQueued || gotCard.Stage != queueStageReviewLoop || gotCard.RetryHeld {
		t.Fatalf("expected board card reopened queued with RetryHeld=false, got %+v", gotCard)
	}

	// Blocked Done DAG item must NOT be allowed to patch via dagOnlyPatch.
	regBlk := envReg.mustEnqueue("r5-reg-blk", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-reg", "RegBlk", "u"
		r.Stage = queueStageImpl
	})
	envReg.c.mu.Lock()
	envReg.c.items[regBlk].Status = queueStatusDone
	envReg.c.items[regBlk].Result = queueResultBlocked
	envReg.c.mu.Unlock()
	if _, st, err := envReg.c.patch(regBlk, mustJSON(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "dddd4444"),
	})); err == nil || st != http.StatusConflict {
		t.Fatalf("blocked Done DAG item must reject dagOnlyPatch with 409, got st=%d err=%v", st, err)
	}

	// 2. dagPrecheck explicit sequence mode (item_ids & train_id) validates external unmerged
	//    same-repo predecessors, walks past legacy Done items, and checks same-repo hard_dep edges.
	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=t@test",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=t@test",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "shared.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "shared.txt")
	runGit("commit", "-m", "base")
	baseSHA := runGit("rev-parse", "HEAD")

	runGit("checkout", "-b", "feat-a")
	if err := os.WriteFile(filepath.Join(repoDir, "shared.txt"), []byte("change-a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("commit", "-am", "feat-a")
	shaA := runGit("rev-parse", "HEAD")

	runGit("checkout", "main")
	runGit("checkout", "-b", "feat-b")
	if err := os.WriteFile(filepath.Join(repoDir, "shared.txt"), []byte("change-b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("commit", "-am", "feat-b")
	shaB := runGit("rev-parse", "HEAD")

	envExt := newQCEnv(t, t.TempDir())
	envExt.c.mu.Lock()
	envExt.c.allowedRepoRoots = []string{repoDir}
	envExt.c.ghPRFetcher = func(ctx context.Context, repo string, pr int) (queueGHPRInfo, error) {
		return queueGHPRInfo{
			State:       "OPEN",
			BaseRefName: "main",
			HeadRefName: "feat-b",
			HeadRefOid:  shaB,
			Mergeable:   "MERGEABLE",
			StatusCheckRollup: []queueGHStatusCheck{
				{Context: "ci/public-worker/unit", State: "SUCCESS"},
			},
		}, nil
	}
	envExt.c.mu.Unlock()

	extA := envExt.mustEnqueue("r5-ext-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ext", "ExtA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence(baseSHA, shaA)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat-a", PRNumber: 101}
	})
	// Legacy Done node between extA and extB to verify findBoardSameRepoPrevs walks past legacy Done.
	legacyMid := envExt.mustEnqueue("r5-legacy-mid", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ext", "LegacyMid", "u"
		r.LinearOrder = []string{extA}
	})
	if _, st, err := envExt.c.patch(legacyMid, mustJSON(t, map[string]any{
		"state":  queueStatusDone,
		"reason": "done legacy",
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark legacyMid done: st=%d err=%v", st, err)
	}
	extB := envExt.mustEnqueue("r5-ext-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ext", "ExtB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(baseSHA, shaB)
		r.LinearOrder = []string{legacyMid}
		r.TrainID = "T-ext"
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat-b", PRNumber: 102}
	})

	// Single-item explicit precheck on extB must validate against external unmerged extA (walking past legacyMid).
	repSingle, st, err := envExt.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs:        []string{extB},
		RepoDir:        repoDir,
		RequireStacked: true,
		CheckGH:        true,
	})
	if err != nil || st != http.StatusOK || repSingle.OK {
		t.Fatalf("expected explicit single-item precheck to fail against external pred, got st=%d err=%v rep=%+v", st, err, repSingle)
	}
	for _, code := range []string{"ERR_STACK_BASE_MISMATCH", "ERR_STACK_ANCESTOR_MISMATCH", "ERR_MERGE_CONFLICT", "ERR_PR_STACK_BASE_MISMATCH"} {
		if !hasFinding(repSingle, code) {
			t.Fatalf("expected %s in single-item explicit precheck, got %+v", code, repSingle.Findings)
		}
	}

	// Explicit train_id precheck on T-ext ([extB]) must also validate against external extA.
	repTrain, st, err := envExt.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		TrainID:        "T-ext",
		RepoDir:        repoDir,
		RequireStacked: true,
		CheckGH:        true,
	})
	if err != nil || st != http.StatusOK || repTrain.OK || !hasFinding(repTrain, "ERR_MERGE_CONFLICT") || !hasFinding(repTrain, "ERR_STACK_BASE_MISMATCH") {
		t.Fatalf("expected explicit train precheck to catch external conflict/base mismatch, got st=%d err=%v rep=%+v", st, err, repTrain)
	}

	// 3. HardDep ERR_ORDER_INVERSION even when predecessor is already Done (unmerged).
	envInv := newQCEnv(t, t.TempDir())
	invA := envInv.mustEnqueue("r5-inv-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-inv", "InvA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(baseSHA, shaA)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat-a"}
	})
	if _, st, err := envInv.c.patch(invA, mustJSON(t, map[string]any{
		"state":  queueStatusDone,
		"reason": "verified",
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark invA done: st=%d err=%v", st, err)
	}
	invB := envInv.mustEnqueue("r5-inv-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-inv", "InvB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence(baseSHA, shaB)
		r.WaitsOn = &queueWaits{IDs: []string{invA}}
		r.RepoRef = &queueRepoRef{Repo: "goodputai/r1", BaseBranch: "main", HeadBranch: "feat-b"}
	})
	if _, st, err := envInv.c.patch(invB, mustJSON(t, map[string]any{
		"state":  queueStatusDone,
		"reason": "verified",
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark invB done: st=%d err=%v", st, err)
	}
	repInv, st, err := envInv.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs: []string{invB, invA},
	})
	if err != nil || st != http.StatusOK || repInv.OK || !hasFinding(repInv, "ERR_ORDER_INVERSION") {
		t.Fatalf("expected ERR_ORDER_INVERSION for reversed Done hard_dep [B, A], got st=%d err=%v rep=%+v", st, err, repInv)
	}
	// Also verify board-wide precheck walks same-repo hard_dep edges for merge-tree conflict check.
	envInv.c.mu.Lock()
	envInv.c.allowedRepoRoots = []string{repoDir}
	envInv.c.mu.Unlock()
	repInvBoard, st, err := envInv.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		Board:   "A",
		RepoDir: repoDir,
	})
	if err != nil || st != http.StatusOK || repInvBoard.OK || !hasFinding(repInvBoard, "ERR_MERGE_CONFLICT") {
		t.Fatalf("expected board-wide precheck to catch merge conflict across same-repo hard_dep, got st=%d err=%v rep=%+v", st, err, repInvBoard)
	}

	// 4. validateQueueRepoDir ancestor-symlink 403-vs-400 existence oracle.
	rootBase := t.TempDir()
	allowedDir := filepath.Join(rootBase, "allowed")
	outsideDir := filepath.Join(rootBase, "outside")
	if err := os.MkdirAll(allowedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(allowedDir, "escape")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(rootBase, "nonexistent_outside"), filepath.Join(allowedDir, "dangling")); err != nil {
		t.Fatal(err)
	}
	if _, st, _ := validateQueueRepoDir(filepath.Join(allowedDir, "escape", "secret.txt"), []string{allowedDir}); st != http.StatusForbidden {
		t.Fatalf("existing subpath under escaping symlink must return 403, got %d", st)
	}
	if _, st, _ := validateQueueRepoDir(filepath.Join(allowedDir, "escape", "nonexistent_secret"), []string{allowedDir}); st != http.StatusForbidden {
		t.Fatalf("nonexistent subpath under escaping symlink must also return 403 (no oracle), got %d", st)
	}
	if _, st, _ := validateQueueRepoDir(filepath.Join(allowedDir, "dangling", "nested"), []string{allowedDir}); st != http.StatusForbidden {
		t.Fatalf("subpath under dangling escaping symlink must return 403, got %d", st)
	}
	if _, st, _ := validateQueueRepoDir(filepath.Join(allowedDir, "normal_missing"), []string{allowedDir}); st != http.StatusBadRequest {
		t.Fatalf("ordinary nonexistent dir inside allowed root must return 400, got %d", st)
	}

	// 5. In-place HeadSHA update on already-aligned item & aligned->merged re-wakes
	//    both Align Ready (for downstream solo_verified) and explicit Train Ready.
	envRW := newQCEnv(t, t.TempDir())
	rwSrc := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
	rwA := envRW.mustEnqueue("r5-rw-a", func(r *queueEnqueueRequest) {
		r.Source = rwSrc
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rw", "RWA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.TrainID = "T-rewake"
	})
	_ = envRW.mustEnqueue("r5-rw-b", func(r *queueEnqueueRequest) {
		r.Source = rwSrc
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rw", "RWB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb1111")
		r.LinearOrder = []string{rwA}
		r.TrainID = "T-rewake"
	})
	countWakes := func(substr string) int {
		envRW.c.mu.Lock()
		defer envRW.c.mu.Unlock()
		n := 0
		for _, it := range envRW.c.items {
			if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, substr) {
				n++
			}
		}
		return n
	}
	alignBefore := countWakes("【Align 就绪】")
	trainBefore := countWakes("【Train Ready｜T-rewake")

	// Rebase rwA onto new head_sha while staying aligned.
	if _, st, err := envRW.c.patch(rwA, mustJSON(t, map[string]any{
		"solo_evidence": map[string]any{"head_sha": "aaaa2222"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("patch rwA head_sha: st=%d err=%v", st, err)
	}
	if countWakes("【Align 就绪】") <= alignBefore {
		t.Fatalf("expected refreshed Align Ready wake after aligned predecessor head_sha update (before=%d, after=%d)", alignBefore, countWakes("【Align 就绪】"))
	}
	if countWakes("【Train Ready｜T-rewake") <= trainBefore {
		t.Fatalf("expected refreshed Train Ready wake after aligned member head_sha update (before=%d, after=%d)", trainBefore, countWakes("【Train Ready｜T-rewake"))
	}

	// Advance rwA aligned -> merged (same head_sha): must emit a fresh Align Ready wake mentioning merged.
	alignBeforeMerge := countWakes("【Align 就绪】")
	if _, st, err := envRW.c.patch(rwA, mustJSON(t, map[string]any{
		"stage": queueStageMerged,
	})); err != nil || st != http.StatusOK {
		t.Fatalf("patch rwA stage=merged: st=%d err=%v", st, err)
	}
	if countWakes("【Align 就绪】") <= alignBeforeMerge {
		t.Fatalf("expected Align Ready wake on aligned->merged transition (before=%d, after=%d)", alignBeforeMerge, countWakes("【Align 就绪】"))
	}
}

func TestQueueDAGRound6Fixes(t *testing.T) {
	mustPatch := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}
	hasFinding := func(r queueDAGPrecheckReport, code string) bool {
		for _, f := range r.Findings {
			if f.Code == code {
				return true
			}
		}
		return false
	}

	// 1. computeTrains must not emit false Ready:true auto-trains on fork/join branches (inDeg[start] != 0).
	envFJ := newQCEnv(t, t.TempDir())
	// Fork: A -> B -> D and A -> C (all solo_verified, no explicit train_id).
	fA := envFJ.mustEnqueue("r6-fork-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fj", "ForkA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "fa111111")
	})
	fB := envFJ.mustEnqueue("r6-fork-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fj", "ForkB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "fb222222")
		r.LinearOrder = []string{fA}
	})
	_ = envFJ.mustEnqueue("r6-fork-c", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fj", "ForkC", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "fc333333")
		r.LinearOrder = []string{fA}
	})
	_ = envFJ.mustEnqueue("r6-fork-d", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fj", "ForkD", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "fd444444")
		r.LinearOrder = []string{fB}
	})
	// Join: J1 -> J3 -> J4 and J2 -> J3.
	j1 := envFJ.mustEnqueue("r6-join-1", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-join", "Join1", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "j1111111")
	})
	j2 := envFJ.mustEnqueue("r6-join-2", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-join", "Join2", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "j2222222")
	})
	j3 := envFJ.mustEnqueue("r6-join-3", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-join", "Join3", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "j3333333")
		r.LinearOrder = []string{j1, j2}
	})
	_ = envFJ.mustEnqueue("r6-join-4", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-join", "Join4", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "j4444444")
		r.LinearOrder = []string{j3}
	})
	dagFJ, err := envFJ.c.dagSnapshot(url.Values{"board": []string{"A"}})
	if err != nil {
		t.Fatalf("dagSnapshot fork/join: %v", err)
	}
	if len(dagFJ.Trains) != 0 {
		t.Fatalf("expected 0 implicit auto-trains on fork/join branches with inDeg>0, got %+v", dagFJ.Trains)
	}

	// 2. PATCH {"stage": ""} on done DAG item is rejected (400) and cannot bypass downstream gates;
	// PATCH {"stage": "impl"} on Coalesce:true item is also rejected (400).
	envSt := newQCEnv(t, t.TempDir())
	stA := envSt.mustEnqueue("r6-st-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-st", "StA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aa111111")
	})
	if _, st, err := envSt.c.patch(stA, mustPatch(t, map[string]any{
		"state":    queueStatusDone,
		"evidence": []string{"done"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark stA done: st=%d err=%v", st, err)
	}
	if _, st, err := envSt.c.patch(stA, mustPatch(t, map[string]any{"stage": ""})); err == nil || st != http.StatusBadRequest {
		t.Fatalf("expected 400 clearing stage on done DAG item, got st=%d err=%v", st, err)
	}
	coalID := envSt.mustEnqueue("r6-coal", func(r *queueEnqueueRequest) {
		r.Coalesce = true
		r.Prompt = "notify"
	})
	if _, st, err := envSt.c.patch(coalID, mustPatch(t, map[string]any{"stage": queueStageImpl})); err == nil || st != http.StatusBadRequest {
		t.Fatalf("expected 400 setting stage on Coalesce item, got st=%d err=%v", st, err)
	}

	// 3. Blocked reply on running aligned item with sibling QueueReceipt rejects sibling receipt
	// AND wakes A.Source even when WakeSourceOnFinish==false; solo_verified gate revert with sibling
	// receipt also wakes A.Source with :solo_gate:<rev>.
	envRec := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
	recA := envRec.mustEnqueue("r6-rec-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rec", "RecA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "ra111111")
		r.Source = src
		r.WakeSourceOnFinish = false
	})
	recS := envRec.mustEnqueue("r6-rec-s", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rec", "RecS", "u"
		r.Source = src
	})
	nowRec := envRec.c.now()
	envRec.c.mu.Lock()
	itRecA := envRec.c.items[recA]
	itRecS := envRec.c.items[recS]
	itRecA.Status = queueStatusRunning
	itRecA.Attempt = "1"
	itRecA.TurnID = "t-rec-1"
	itRecA.DispatchedAt = &nowRec
	itRecA.DispatchQueue = []queueBrief{{ID: recS, Revision: itRecS.Revision}}
	envRec.c.mu.Unlock()

	if st, err := envRec.c.report(recA, "finished", queueTurnReport{
		Attempt:   "1",
		TurnID:    "t-rec-1",
		Status:    queueReportDone,
		FirstLine: "【阻塞】环境异常",
		Tail:      "【阻塞】环境异常",
		QueueReceipt: &queueTurnReceipt{
			Items: []queueTurnAction{{ID: recS, Action: "done", Reason: "should be rejected"}},
		},
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked aligned with sibling receipt: st=%d err=%v", st, err)
	}
	envRec.c.mu.Lock()
	gotRecS := envRec.c.items[recS].clone()
	gotRecA := envRec.c.items[recA].clone()
	wakeCountA := 0
	for _, it := range envRec.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+recA+":") {
			wakeCountA++
		}
	}
	envRec.c.mu.Unlock()
	if gotRecS.Status != queueStatusQueued {
		t.Fatalf("expected sibling S to remain queued when blocked aligned receipt rejected, got %s", gotRecS.Status)
	}
	if gotRecA.Status != queueStatusQueued || !gotRecA.RetryHeld || !strings.HasPrefix(gotRecA.LastError, "【阻塞】") {
		t.Fatalf("expected recA reverted queued+RetryHeld+LastError, got status=%s retryHeld=%v lastErr=%q", gotRecA.Status, gotRecA.RetryHeld, gotRecA.LastError)
	}
	if wakeCountA == 0 {
		t.Fatalf("expected recA.Source to be woken on blocked aligned revert even when WakeSourceOnFinish=false")
	}

	// Normal turn at stage=impl reverted by solo_verified gate with sibling receipt still wakes primary source.
	recG := envRec.mustEnqueue("r6-rec-gate", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rec", "RecGate", "u"
		r.Stage = queueStageImpl
		r.Source = src
		r.WakeSourceOnFinish = false
	})
	recGS := envRec.mustEnqueue("r6-rec-gate-s", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rec", "RecGateS", "u"
		r.Source = src
	})
	envRec.c.mu.Lock()
	itG := envRec.c.items[recG]
	itGS := envRec.c.items[recGS]
	itG.Status = queueStatusRunning
	itG.Attempt = "1"
	itG.TurnID = "t-gate-1"
	itG.DispatchedAt = &nowRec
	itG.DispatchQueue = []queueBrief{{ID: recGS, Revision: itGS.Revision}}
	envRec.c.mu.Unlock()
	if st, err := envRec.c.report(recG, "finished", queueTurnReport{
		Attempt: "1",
		TurnID:  "t-gate-1",
		Status:  queueReportDone,
		Tail:    "finished impl",
		QueueReceipt: &queueTurnReceipt{
			Items: []queueTurnAction{{ID: recGS, Action: "done", Reason: "sibling done"}},
		},
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report gate revert with sibling receipt: st=%d err=%v", st, err)
	}
	envRec.c.mu.Lock()
	gateWakes := 0
	for _, it := range envRec.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+recG+":") && strings.Contains(it.IdempotencyKey, ":solo_gate:") {
			gateWakes++
		}
	}
	envRec.c.mu.Unlock()
	if gateWakes != 1 {
		t.Fatalf("expected 1 :solo_gate: wake for recG even with sibling receipt, got %d", gateWakes)
	}

	// 4. GET /v1/queue/dag?board=A&open=true keeps completed-turn unmerged solo_verified/aligned items
	// consistent with Trains and Edges, while excluding merged, cancelled, and legacy done items.
	envOpen := newQCEnv(t, t.TempDir())
	oA := envOpen.mustEnqueue("r6-open-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-open", "OpenA", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "oa111111")
		r.TrainID = "T-open"
	})
	oB := envOpen.mustEnqueue("r6-open-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-open", "OpenB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "ob222222")
		r.LinearOrder = []string{oA}
		r.TrainID = "T-open"
	})
	oMerged := envOpen.mustEnqueue("r6-open-m", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-open", "MergedM", "u"
		r.Stage = queueStageMerged
		r.SoloEvidence = fullSoloEvidence("11111111", "om333333")
	})
	for _, id := range []string{oA, oB, oMerged} {
		if _, st, err := envOpen.c.patch(id, mustPatch(t, map[string]any{
			"state":    queueStatusDone,
			"evidence": []string{"done"},
		})); err != nil || st != http.StatusOK {
			t.Fatalf("mark %s done: st=%d err=%v", id, st, err)
		}
	}
	dagOpen, err := envOpen.c.dagSnapshot(url.Values{"board": []string{"A"}, "open": []string{"true"}})
	if err != nil {
		t.Fatalf("dagSnapshot open=true: %v", err)
	}
	nodeIDs := map[string]bool{}
	for _, n := range dagOpen.Nodes {
		nodeIDs[n.ID] = true
	}
	if !nodeIDs[oA] || !nodeIDs[oB] || nodeIDs[oMerged] {
		t.Fatalf("expected open=true nodes to include unmerged solo_verified [oA,oB] and exclude merged oMerged; got %+v", nodeIDs)
	}
	if len(dagOpen.Edges) != 1 || dagOpen.Edges[0].From != oA || dagOpen.Edges[0].To != oB {
		t.Fatalf("expected open=true edge oA->oB, got %+v", dagOpen.Edges)
	}
	if len(dagOpen.Trains) != 1 || dagOpen.Trains[0].TrainID != "T-open" || !dagOpen.Trains[0].Ready {
		t.Fatalf("expected ready train T-open matching open nodes, got %+v", dagOpen.Trains)
	}

	// 5. hard_dep_unblocked re-wakes downstream after DAG regression + re-completion, and Attempt is cleared.
	envHD := newQCEnv(t, t.TempDir())
	hdUp := envHD.mustEnqueue("r6-hd-up", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-hd", "HDUp", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "hu111111")
	})
	_ = envHD.mustEnqueue("r6-hd-down", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-hd", "HDDown", "u"
		r.Stage = queueStageImpl
		r.WaitsOn = &queueWaits{IDs: []string{hdUp}}
		r.Source = src
	})
	countHDWakes := func() int {
		envHD.c.mu.Lock()
		defer envHD.c.mu.Unlock()
		n := 0
		for _, it := range envHD.c.items {
			if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【HardDep 解除】") {
				n++
			}
		}
		return n
	}
	nowHD := envHD.c.now()
	envHD.c.mu.Lock()
	envHD.c.items[hdUp].Status = queueStatusRunning
	envHD.c.items[hdUp].Attempt = "1"
	envHD.c.items[hdUp].TurnID = "t-hu-1"
	envHD.c.items[hdUp].DispatchedAt = &nowHD
	envHD.c.mu.Unlock()
	if st, err := envHD.c.report(hdUp, "finished", queueTurnReport{Attempt: "1", TurnID: "t-hu-1", Status: queueReportDone, Tail: "ok1"}); err != nil || st != http.StatusOK {
		t.Fatalf("first hdUp finish: st=%d err=%v", st, err)
	}
	if countHDWakes() != 1 {
		t.Fatalf("expected 1 HardDep wake after first completion, got %d", countHDWakes())
	}
	regressed, st, err := envHD.c.patch(hdUp, mustPatch(t, map[string]any{
		"stage":  queueStageReviewLoop,
		"reason": "semantic conflict",
	}))
	if err != nil || st != http.StatusOK {
		t.Fatalf("regress hdUp: st=%d err=%v", st, err)
	}
	if regressed.Attempt != "" {
		t.Fatalf("expected regressed hdUp Attempt cleared, got %q", regressed.Attempt)
	}
	if _, st, err := envHD.c.patch(hdUp, mustPatch(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": map[string]any{"head_sha": "hu222222"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("re-verify hdUp: st=%d err=%v", st, err)
	}
	envHD.c.mu.Lock()
	envHD.c.items[hdUp].Status = queueStatusRunning
	envHD.c.items[hdUp].RetryHeld = false
	envHD.c.items[hdUp].Attempt = "2"
	envHD.c.items[hdUp].TurnID = "t-hu-2"
	envHD.c.items[hdUp].DispatchedAt = &nowHD
	envHD.c.mu.Unlock()
	if st, err := envHD.c.report(hdUp, "finished", queueTurnReport{Attempt: "2", TurnID: "t-hu-2", Status: queueReportDone, Tail: "ok2"}); err != nil || st != http.StatusOK {
		t.Fatalf("second hdUp finish: st=%d err=%v", st, err)
	}
	if countHDWakes() != 2 {
		t.Fatalf("expected 2nd HardDep wake after regression & re-completion, got %d", countHDWakes())
	}

	// 6. dagPrecheck sameRepoPrevs transitive reduction (multi-repo diamond & explicit train with transitive WaitsOn).
	envTR := newQCEnv(t, t.TempDir())
	trDir := t.TempDir()
	envTR.c.allowedRepoRoots = []string{trDir}
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", trDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(trDir, "base.txt"), []byte("base\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "base")
	baseSHA := runGit("rev-parse", "HEAD")

	runGit("checkout", "-b", "feat/p1")
	if err := os.WriteFile(filepath.Join(trDir, "p1.txt"), []byte("p1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "p1")
	p1SHA := runGit("rev-parse", "HEAD")

	runGit("checkout", "-b", "feat/p3")
	if err := os.WriteFile(filepath.Join(trDir, "p3.txt"), []byte("p3\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "p3")
	p3SHA := runGit("rev-parse", "HEAD")

	runGit("checkout", "-b", "feat/p4")
	if err := os.WriteFile(filepath.Join(trDir, "p4.txt"), []byte("p4\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "p4")
	p4SHA := runGit("rev-parse", "HEAD")

	// Multi-repo diamond: P1(ext) -> P2(sglang) -> P4(ext) AND P1(ext) -> P3(ext) -> P4(ext).
	p1ID := envTR.mustEnqueue("r6-tr-p1", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-tr", "P1", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence(baseSHA, p1SHA)
		r.RepoRef = &queueRepoRef{Repo: "goodputai/ext", BaseBranch: "main", HeadBranch: "feat/p1", HeadSHA: p1SHA}
	})
	p2ID := envTR.mustEnqueue("r6-tr-p2", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-tr", "P2", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("22222222", "s2222222")
		r.LinearOrder = []string{p1ID}
		r.RepoRef = &queueRepoRef{Repo: "goodputai/sglang", BaseBranch: "main", HeadBranch: "feat/p2", HeadSHA: "s2222222"}
	})
	p3ID := envTR.mustEnqueue("r6-tr-p3", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-tr", "P3", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence(p1SHA, p3SHA)
		r.LinearOrder = []string{p1ID}
		r.RepoRef = &queueRepoRef{Repo: "goodputai/ext", BaseBranch: "feat/p1", HeadBranch: "feat/p3", HeadSHA: p3SHA}
	})
	p4ID := envTR.mustEnqueue("r6-tr-p4", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-tr", "P4", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence(p3SHA, p4SHA)
		r.LinearOrder = []string{p2ID, p3ID}
		r.RepoRef = &queueRepoRef{Repo: "goodputai/ext", BaseBranch: "feat/p3", HeadBranch: "feat/p4", HeadSHA: p4SHA}
	})
	repDiamond, st, err := envTR.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		Board:          "A",
		RepoDirs:       map[string]string{"goodputai/ext": trDir},
		RequireStacked: true,
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("diamond precheck: st=%d err=%v", st, err)
	}
	if hasFinding(repDiamond, "ERR_STACK_BASE_MISMATCH") {
		t.Fatalf("expected transitive reduction to eliminate false ERR_STACK_BASE_MISMATCH on multi-repo diamond, got %+v", repDiamond.Findings)
	}
	// Explicit train [P3, P4] where P4 also has transitive edge to external P1 must not fail against P1.
	repExplicitTR, st, err := envTR.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{
		ItemIDs:        []string{p3ID, p4ID},
		RepoDirs:       map[string]string{"goodputai/ext": trDir},
		RequireStacked: true,
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("explicit transitive precheck: st=%d err=%v", st, err)
	}
	if hasFinding(repExplicitTR, "ERR_STACK_BASE_MISMATCH") {
		t.Fatalf("expected explicit seq transitive reduction to drop external ancestor P1 for P4, got %+v", repExplicitTR.Findings)
	}

	// 7. validateQueueRepoDir two-hop escaping symlink returns 403 uniformly regardless of target existence.
	rootDir := t.TempDir()
	outsideDir := t.TempDir()
	existingTarget := filepath.Join(outsideDir, "exists")
	if err := os.MkdirAll(existingTarget, 0755); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(rootDir, "escape")
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatal(err)
	}
	hopExist := filepath.Join(rootDir, "hop_exist")
	if err := os.Symlink(filepath.Join(escapeLink, "exists"), hopExist); err != nil {
		t.Fatal(err)
	}
	hopMissing := filepath.Join(rootDir, "hop_missing")
	if err := os.Symlink(filepath.Join(escapeLink, "does_not_exist"), hopMissing); err != nil {
		t.Fatal(err)
	}
	hopRelDotDot := filepath.Join(rootDir, "hop_rel_dotdot")
	if err := os.Symlink("escape/../exists", hopRelDotDot); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{hopExist, hopMissing, hopRelDotDot} {
		if _, code, err := validateQueueRepoDir(p, []string{rootDir}); code != http.StatusForbidden || err == nil {
			t.Fatalf("expected 403 Forbidden for two-hop escaping symlink %q, got code=%d err=%v", p, code, err)
		}
	}
	if _, code, err := validateQueueRepoDir(rootDir, []string{filepath.Join(outsideDir, "no_such_root")}); code != http.StatusForbidden || err == nil || !strings.Contains(err.Error(), "no existing directories") {
		t.Fatalf("expected 403 'no existing directories' for misconfigured allowed_repo_roots, got code=%d err=%v", code, err)
	}
}

func TestQueueDAGRound7Fixes(t *testing.T) {
	mustPatchReq := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}

	// 1. GET /v1/queue/dag?open=true WITHOUT board/line must exclude fully-merged trains
	//    while preserving partially-merged active streaming trains.
	envOpen := newQCEnv(t, t.TempDir())
	done1 := envOpen.mustEnqueue("r7-done-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-done", "Done1", "u"
		r.TrainID = "T-done"
		r.Stage = queueStageMerged
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
	})
	done2 := envOpen.mustEnqueue("r7-done-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-done", "Done2", "u"
		r.TrainID = "T-done"
		r.LinearOrder = []string{done1}
		r.Stage = queueStageMerged
		r.SoloEvidence = fullSoloEvidence("aaaa1111", "bbbb2222")
	})
	for _, id := range []string{done1, done2} {
		if _, st, err := envOpen.c.patch(id, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"merged"}})); err != nil || st != http.StatusOK {
			t.Fatalf("mark %s done failed: st=%d err=%v", id, st, err)
		}
	}
	str1 := envOpen.mustEnqueue("r7-str-1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-str", "Str1", "u"
		r.TrainID = "T-stream"
		r.Stage = queueStageMerged
		r.SoloEvidence = fullSoloEvidence("11111111", "cccc3333")
	})
	if _, st, err := envOpen.c.patch(str1, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"merged"}})); err != nil || st != http.StatusOK {
		t.Fatalf("mark str1 done failed: st=%d err=%v", st, err)
	}
	str2 := envOpen.mustEnqueue("r7-str-2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-str", "Str2", "u"
		r.TrainID = "T-stream"
		r.LinearOrder = []string{str1}
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("cccc3333", "dddd4444")
	})
	if _, st, err := envOpen.c.patch(str2, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"solo"}})); err != nil || st != http.StatusOK {
		t.Fatalf("mark str2 done failed: st=%d err=%v", st, err)
	}
	openView, err := envOpen.c.dagSnapshot(url.Values{"open": []string{"true"}})
	if err != nil {
		t.Fatalf("dagSnapshot(open=true) failed: %v", err)
	}
	if len(openView.Trains) != 1 || openView.Trains[0].TrainID != "T-stream" {
		t.Fatalf("expected only active streaming train T-stream in open=true without board/line, got %+v", openView.Trains)
	}

	// 2. doneItem with tool_step_limit on pre-solo_verified DAG item must keep "solo_verified gate:"
	//    prefix, isolate wake key via :solo_gate:<rev>, surface both in prompt, and still allow
	//    subsequent manual PATCH completion on the same Attempt to wake Source.
	envStep := newQCEnv(t, t.TempDir())
	srcStep := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
	stepID := envStep.mustEnqueue("r7-step-gate", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-step", "StepGate", "u"
		r.Stage = queueStageImpl
		r.Source = srcStep
		r.WakeSourceOnFinish = true
	})
	nowStep := envStep.c.now()
	envStep.c.mu.Lock()
	itStep := envStep.c.items[stepID]
	itStep.Status = queueStatusRunning
	itStep.Attempt = "att-1"
	itStep.TurnID = "turn-step-1"
	itStep.DispatchedAt = &nowStep
	itStep.StartedAt = &nowStep
	envStep.c.mu.Unlock()
	if st, err := envStep.c.report(stepID, "finished", queueTurnReport{
		Attempt: "att-1",
		TurnID:  "turn-step-1",
		Status:  queueReportDone,
		Reason:  queueReasonToolStepLimit,
		Tail:    "hit tool step limit before finishing",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report tool_step_limit failed: st=%d err=%v", st, err)
	}
	envStep.c.mu.Lock()
	gotStep := envStep.c.items[stepID].clone()
	envStep.c.mu.Unlock()
	if gotStep.Status != queueStatusQueued || !strings.HasPrefix(gotStep.Reason, "solo_verified gate:") || !strings.Contains(gotStep.Reason, queueReasonToolStepLimit) {
		t.Fatalf("expected queued with solo_verified gate + tool_step_limit reason, got status=%s reason=%q", gotStep.Status, gotStep.Reason)
	}
	var stepGatePrompt string
	envStep.c.mu.Lock()
	for _, it := range envStep.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+stepID+":att-1:solo_gate:") {
			stepGatePrompt = it.Prompt
		}
	}
	envStep.c.mu.Unlock()
	if stepGatePrompt == "" || !strings.Contains(stepGatePrompt, "solo_verified gate:") || !strings.Contains(stepGatePrompt, queueReasonToolStepLimit) {
		t.Fatalf("expected solo_gate wake prompt containing gate + tool_step_limit, got %q", stepGatePrompt)
	}
	doneStep, st, err := envStep.c.patch(stepID, mustPatchReq(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "eeee5555"),
		"state":         queueStatusDone,
		"evidence":      []string{"manually verified"},
	}))
	if err != nil || st != http.StatusOK {
		t.Fatalf("manual patch to solo_verified+done failed: st=%d err=%v", st, err)
	}
	wantStepKey := fmt.Sprintf("cb:%s:r%d", stepID, doneStep.Revision)
	foundRealStepWake := false
	envStep.c.mu.Lock()
	for _, it := range envStep.c.items {
		if it.Kind == queueKindCompletion && it.IdempotencyKey == wantStepKey {
			foundRealStepWake = true
		}
	}
	envStep.c.mu.Unlock()
	if !foundRealStepWake {
		t.Fatalf("expected manual PATCH completion after tool_step_limit gate revert to emit %s wake", wantStepKey)
	}

	// 3. Manual PATCH completion -> reopenDAGRegression -> manual PATCH completion with Attempt==""
	//    must wake Source both times, while redundant PATCH(stage=aligned, state=完成) must not re-wake.
	envRep := newQCEnv(t, t.TempDir())
	repID := envRep.mustEnqueue("r7-rep-manual", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-rep", "RepManual", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.Source = srcStep
		r.WakeSourceOnFinish = true
	})
	if _, st, err := envRep.c.patch(repID, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"done1"}})); err != nil || st != http.StatusOK {
		t.Fatalf("first manual done failed: st=%d err=%v", st, err)
	}
	if _, st, err := envRep.c.patch(repID, mustPatchReq(t, map[string]any{"stage": queueStageReviewLoop, "reason": "semantic conflict"})); err != nil || st != http.StatusOK {
		t.Fatalf("reopenDAGRegression failed: st=%d err=%v", st, err)
	}
	if _, st, err := envRep.c.patch(repID, mustPatchReq(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "bbbb2222"),
		"state":         queueStatusDone,
		"evidence":      []string{"done2"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("second manual done failed: st=%d err=%v", st, err)
	}
	// Advancing stage on already-Done item should not emit a 3rd completion wake.
	if _, st, err := envRep.c.patch(repID, mustPatchReq(t, map[string]any{
		"stage": queueStageAligned,
	})); err != nil || st != http.StatusOK {
		t.Fatalf("advance to aligned failed: st=%d err=%v", st, err)
	}
	repWakes := 0
	envRep.c.mu.Lock()
	for _, it := range envRep.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+repID+":r") {
			repWakes++
		}
	}
	envRep.c.mu.Unlock()
	if repWakes != 2 {
		t.Fatalf("expected exactly 2 completion wakes across 2 manual completions (none on redundant state=done), got %d", repWakes)
	}

	// 4. Negative repo_ref.pr_number rejected with 400 on both enqueue and patch.
	if _, st, err := envRep.c.enqueue(queueEnqueueRequest{
		IdempotencyKey: "r7-neg-pr-enq",
		Board:          boardPtr("A"), Line: "L-rep", Title: "NegPR", Owner: "u",
		Stage:   queueStageImpl,
		RepoRef: &queueRepoRef{Repo: "goodputai/test", PRNumber: -5},
	}); st != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 on negative pr_number in enqueue, got st=%d err=%v", st, err)
	}
	if _, st, err := envRep.c.patch(repID, mustPatchReq(t, map[string]any{
		"repo_ref": map[string]any{"pr_number": -1},
	})); st != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 on negative pr_number in patch, got st=%d err=%v", st, err)
	}

	// 5. validateQueueRepoDir must reject symlink traversing <regular_file>/.. inside allowed_repo_roots with 400 (POSIX ENOTDIR).
	rootDir := filepath.Join(t.TempDir(), "allowed")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	regFile := filepath.Join(rootDir, "not_a_dir.txt")
	if err := os.WriteFile(regFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fileDotDotLink := filepath.Join(rootDir, "file_dotdot")
	if err := os.Symlink("not_a_dir.txt/..", fileDotDotLink); err != nil {
		t.Fatal(err)
	}
	if _, code, err := validateQueueRepoDir(fileDotDotLink, []string{rootDir}); code != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 for symlink <regular_file>/.. inside allowed root, got code=%d err=%v", code, err)
	}
}

func TestQueueDAGRound8Fixes(t *testing.T) {
	mustPatchReq := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}

	// 1a. Blocked Done DAG item in explicit train: stage mutation still rejected (409),
	//     strict train-eject-only (train_id="") succeeds (200) and unblocks Train Ready.
	envEj := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
	blkEj := envEj.mustEnqueue("r8-blk-ej", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "BlkEj", "u"
		r.Stage = queueStageImpl
		r.TrainID = "T-eject"
		r.Source = src
	})
	_ = envEj.mustEnqueue("r8-ok-ej1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "OkEj1", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.TrainID = "T-eject"
		r.Source = src
	})
	_ = envEj.mustEnqueue("r8-ok-ej2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-ej", "OkEj2", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb2222")
		r.TrainID = "T-eject"
		r.Source = src
	})
	nowEj := envEj.c.now()
	envEj.c.mu.Lock()
	envEj.c.items[blkEj].Status = queueStatusRunning
	envEj.c.items[blkEj].Attempt = "1"
	envEj.c.items[blkEj].TurnID = "t-ej-1"
	envEj.c.items[blkEj].DispatchedAt = &nowEj
	envEj.c.mu.Unlock()
	if st, err := envEj.c.report(blkEj, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-ej-1", Status: queueReportDone,
		FirstLine: "【阻塞】missing permission",
		Tail:      "【阻塞】missing permission",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked on blkEj failed: st=%d err=%v", st, err)
	}
	envEj.c.mu.Lock()
	if envEj.c.items[blkEj].Status != queueStatusDone || envEj.c.items[blkEj].Result != queueResultBlocked {
		t.Fatalf("expected blkEj Done+Blocked, got status=%s result=%s", envEj.c.items[blkEj].Status, envEj.c.items[blkEj].Result)
	}
	envEj.c.mu.Unlock()
	// Stage/evidence mutation on blocked Done item must still be rejected with 409.
	if _, st, err := envEj.c.patch(blkEj, mustPatchReq(t, map[string]any{
		"train_id": "",
		"stage":    queueStageReviewLoop,
	})); st != http.StatusConflict || err == nil {
		t.Fatalf("expected 409 when mutating stage alongside train_id on blocked Done item, got st=%d err=%v", st, err)
	}
	// Pure train_id="" eject must succeed and wake Train Ready for T-eject.
	if _, st, err := envEj.c.patch(blkEj, mustPatchReq(t, map[string]any{
		"train_id": "",
		"reason":   "eject blocked node",
	})); err != nil || st != http.StatusOK {
		t.Fatalf("pure train_id='' eject on blocked Done item failed: st=%d err=%v", st, err)
	}
	foundEjReady := false
	envEj.c.mu.Lock()
	for _, it := range envEj.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜T-eject｜") {
			foundEjReady = true
		}
	}
	envEj.c.mu.Unlock()
	if !foundEjReady {
		t.Fatalf("expected Train Ready wake for T-eject after ejecting blocked node")
	}

	// 1b. Resolving a blocked DAG train member via Follows excludes it from computeTrains,
	//     dagPrecheck, and immediately triggers Train Ready.
	envFol := newQCEnv(t, t.TempDir())
	blkFol := envFol.mustEnqueue("r8-blk-fol", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fol", "BlkFol", "u"
		r.Stage = queueStageImpl
		r.TrainID = "T-follow"
		r.Source = src
	})
	_ = envFol.mustEnqueue("r8-ok-fol1", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fol", "OkFol1", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "cccc3333")
		r.TrainID = "T-follow"
		r.Source = src
	})
	_ = envFol.mustEnqueue("r8-ok-fol2", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fol", "OkFol2", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "dddd4444")
		r.TrainID = "T-follow"
		r.Source = src
	})
	nowFol := envFol.c.now()
	envFol.c.mu.Lock()
	envFol.c.items[blkFol].Status = queueStatusRunning
	envFol.c.items[blkFol].Attempt = "1"
	envFol.c.items[blkFol].TurnID = "t-fol-1"
	envFol.c.items[blkFol].DispatchedAt = &nowFol
	envFol.c.mu.Unlock()
	if st, err := envFol.c.report(blkFol, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-fol-1", Status: queueReportDone,
		FirstLine: "【阻塞】broken env",
		Tail:      "【阻塞】broken env",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked on blkFol failed: st=%d err=%v", st, err)
	}
	envFol.c.mu.Lock()
	if envFol.c.items[blkFol].Status != queueStatusDone || envFol.c.items[blkFol].Result != queueResultBlocked {
		t.Fatalf("expected blkFol Done+Blocked, got status=%s result=%s", envFol.c.items[blkFol].Status, envFol.c.items[blkFol].Result)
	}
	envFol.c.mu.Unlock()
	// Resolve blkFol via Follows (even with a non-train follow-up card) -> T-follow becomes Ready immediately!
	_ = envFol.mustEnqueue("r8-resolve-fol", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fol", "ResolveFol", "u"
		r.Follows = blkFol
	})
	trainsFol, err := envFol.c.trainSnapshots(url.Values{})
	if err != nil || len(trainsFol) != 1 || !trainsFol[0].Ready || slices.Contains(trainsFol[0].Nodes, blkFol) {
		t.Fatalf("expected T-follow ready without resolved blocker %s, got %+v err=%v", blkFol, trainsFol, err)
	}
	foundFolReady := false
	envFol.c.mu.Lock()
	for _, it := range envFol.c.items {
		if it.Kind == queueKindCompletion && strings.Contains(it.Prompt, "【Train Ready｜T-follow｜") {
			foundFolReady = true
		}
	}
	envFol.c.mu.Unlock()
	if !foundFolReady {
		t.Fatalf("expected Train Ready wake for T-follow immediately upon Follows resolution")
	}
	repFol, stFol, errFol := envFol.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{TrainID: "T-follow"})
	if errFol != nil || stFol != http.StatusOK || !repFol.OK || slices.Contains(repFol.OrderedIDs, blkFol) {
		t.Fatalf("expected precheck OK without resolved blocker, got st=%d err=%v rep=%+v", stFol, errFol, repFol)
	}

	// 2. Empty trains JSON marshals as [] (never null) in both /trains and /dag.
	envEmpty := newQCEnv(t, t.TempDir())
	emptyTrains, err := envEmpty.c.trainSnapshots(url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := json.Marshal(emptyTrains)
	if err != nil || string(tb) != "[]" {
		t.Fatalf("expected empty trains JSON '[]', got %q (err=%v)", string(tb), err)
	}
	emptyDAG, err := envEmpty.c.dagSnapshot(url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	db, err := json.Marshal(emptyDAG)
	if err != nil || !strings.Contains(string(db), `"trains":[]`) {
		t.Fatalf("expected empty dag JSON to contain '\"trains\":[]', got %s (err=%v)", string(db), err)
	}

	// 3. Manual PATCH state=完成 on a DAG item after a failed turn must still wake Source.
	envFail := newQCEnv(t, t.TempDir())
	failID := envFail.mustEnqueue("r8-fail-recover", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-fail", "FailRecover", "u"
		r.Stage = queueStageImpl
		r.Source = src
		r.WakeSourceOnFinish = true
	})
	nowFail := envFail.c.now()
	envFail.c.mu.Lock()
	envFail.c.items[failID].Status = queueStatusRunning
	envFail.c.items[failID].Attempt = "att-1"
	envFail.c.items[failID].TurnID = "t-fail-1"
	envFail.c.items[failID].DispatchedAt = &nowFail
	envFail.c.mu.Unlock()
	if st, err := envFail.c.report(failID, "finished", queueTurnReport{
		Attempt: "att-1", TurnID: "t-fail-1", Status: queueReportFailed, Reason: "executor_failed",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report failed turn: st=%d err=%v", st, err)
	}
	doneFail, st, err := envFail.c.patch(failID, mustPatchReq(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "eeee5555"),
		"state":         queueStatusDone,
		"evidence":      []string{"manual recovery"},
	}))
	if err != nil || st != http.StatusOK {
		t.Fatalf("manual patch done after failed turn: st=%d err=%v", st, err)
	}
	hasFailureWake, hasRecoveryWake := false, false
	wantRecoveryKey := fmt.Sprintf("cb:%s:r%d", failID, doneFail.Revision)
	envFail.c.mu.Lock()
	for _, it := range envFail.c.items {
		if it.Kind == queueKindCompletion {
			if it.IdempotencyKey == "cb:"+failID+":att-1" {
				hasFailureWake = true
			}
			if it.IdempotencyKey == wantRecoveryKey {
				hasRecoveryWake = true
			}
		}
	}
	envFail.c.mu.Unlock()
	if !hasFailureWake || !hasRecoveryWake {
		t.Fatalf("expected both failure wake cb:%s:att-1 (%v) and manual recovery wake %s (%v)", failID, hasFailureWake, wantRecoveryKey, hasRecoveryWake)
	}

	// 4. Explicit caller verified_at preserved on head_sha update; validQueueGitRef rejects '..'.
	customAt := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	evPatched, stEV, errEV := envFail.c.patch(failID, mustPatchReq(t, map[string]any{
		"solo_evidence": map[string]any{
			"head_sha":    "ffff6666",
			"verified_at": customAt.Format(time.RFC3339),
		},
	}))
	if errEV != nil || stEV != http.StatusOK || evPatched.SoloEvidence == nil || evPatched.SoloEvidence.VerifiedAt == nil || !evPatched.SoloEvidence.VerifiedAt.Equal(customAt) {
		t.Fatalf("expected explicit verified_at %v preserved on head_sha update, got st=%d err=%v ev=%+v", customAt, stEV, errEV, evPatched)
	}
	if validQueueGitRef("a..b") {
		t.Fatalf("expected validQueueGitRef to reject 'a..b'")
	}
}

func TestQueueDAGRound9Fixes(t *testing.T) {
	mustPatchReq := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}

	// 1. Receipt self-superseding a pre-solo_verified DAG order preserves Executor so /restore succeeds.
	envSup := newQCEnv(t, t.TempDir())
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
	supA := envSup.mustEnqueue("r9-sup-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-sup", "SupA", "u"
		r.Stage = queueStageImpl
		r.Source = src
	})
	supB := envSup.mustEnqueue("r9-sup-b", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-sup", "SupB", "u"
		r.Stage = queueStageImpl
		r.Source = src
	})
	nowSup := envSup.c.now()
	envSup.c.mu.Lock()
	itSupA := envSup.c.items[supA]
	itSupB := envSup.c.items[supB]
	itSupA.Status = queueStatusRunning
	itSupA.Attempt = "1"
	itSupA.TurnID = "t-sup-1"
	itSupA.DispatchedAt = &nowSup
	itSupA.DispatchQueue = []queueBrief{{ID: supB, Revision: itSupB.Revision}}
	envSup.c.mu.Unlock()
	if st, err := envSup.c.report(supA, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-sup-1", Status: queueReportDone, Tail: "folded into B",
		QueueReceipt: &queueTurnReceipt{
			Items: []queueTurnAction{{ID: supA, Action: "superseded", By: supB, Reason: "folded into B"}},
		},
	}); err != nil || st != http.StatusOK {
		t.Fatalf("self-supersede receipt on pre-solo_verified DAG order failed: st=%d err=%v", st, err)
	}
	envSup.c.mu.Lock()
	gotSupA := envSup.c.items[supA].clone()
	envSup.c.mu.Unlock()
	if gotSupA.Status != queueStatusCancelled || gotSupA.SupersededBy != supB || gotSupA.Executor == nil {
		t.Fatalf("expected supA cancelled+superseded with Executor preserved, got status=%s by=%s exec=%v",
			gotSupA.Status, gotSupA.SupersededBy, gotSupA.Executor)
	}
	if st, err := envSup.c.restoreSuperseded(supA, *src, "undo fold"); err != nil || st != http.StatusOK {
		t.Fatalf("restoreSuperseded after self-supersede on pre-solo_verified DAG order failed: st=%d err=%v", st, err)
	}
	envSup.c.mu.Lock()
	restoredStatus := envSup.c.items[supA].Status
	envSup.c.mu.Unlock()
	if restoredStatus != queueStatusQueued {
		t.Fatalf("expected restored supA queued, got %s", restoredStatus)
	}

	// 2. Enqueue and patch reject train_id != "" when stage == "".
	envTr := newQCEnv(t, t.TempDir())
	if _, st, err := envTr.c.enqueue(queueEnqueueRequest{
		IdempotencyKey: "r9-tr-nostage",
		Board:          boardPtr("A"),
		Line:           "L-tr",
		Title:          "NoStageTrain",
		Owner:          "u",
		TrainID:        "T-brick",
	}); st != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 on enqueue train_id without stage, got st=%d err=%v", st, err)
	}
	legID := envTr.mustEnqueue("r9-leg", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-tr", "Leg", "u"
	})
	if _, st, err := envTr.c.patch(legID, mustPatchReq(t, map[string]any{"train_id": "T-brick"})); st != http.StatusBadRequest || err == nil {
		t.Fatalf("expected 400 on patch train_id without stage, got st=%d err=%v", st, err)
	}

	// 3. dagSnapshot(open=true) retains unresolved blocked DAG node (consistent with Trains and Edges)
	//    and excludes it once resolved via Follows.
	envBlk := newQCEnv(t, t.TempDir())
	blkA := envBlk.mustEnqueue("r9-blk-a", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkA", "u"
		r.Stage = queueStageImpl
		r.TrainID = "T-blk"
		r.Source = src
	})
	blkB := envBlk.mustEnqueue("r9-blk-b", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkB", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.LinearOrder = []string{blkA}
		r.TrainID = "T-blk"
		r.Source = src
	})
	nowBlk := envBlk.c.now()
	envBlk.c.mu.Lock()
	envBlk.c.items[blkA].Status = queueStatusRunning
	envBlk.c.items[blkA].Attempt = "1"
	envBlk.c.items[blkA].TurnID = "t-blk-1"
	envBlk.c.items[blkA].DispatchedAt = &nowBlk
	envBlk.c.mu.Unlock()
	if st, err := envBlk.c.report(blkA, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-blk-1", Status: queueReportDone,
		FirstLine: "【阻塞】missing permission", Tail: "【阻塞】missing permission",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked on blkA: st=%d err=%v", st, err)
	}
	openUnres, err := envBlk.c.dagSnapshot(url.Values{"board": []string{"A"}, "open": []string{"true"}})
	if err != nil {
		t.Fatal(err)
	}
	hasNode := func(view queueDAGView, id string) bool {
		for _, n := range view.Nodes {
			if n.ID == id {
				return true
			}
		}
		return false
	}
	if !hasNode(openUnres, blkA) || !hasNode(openUnres, blkB) {
		t.Fatalf("expected unresolved blocked node %s and %s in dag?open=true, got nodes=%+v", blkA, blkB, openUnres.Nodes)
	}
	if len(openUnres.Edges) != 1 || openUnres.Edges[0].From != blkA || openUnres.Edges[0].To != blkB {
		t.Fatalf("expected edge %s->%s in dag?open=true, got %+v", blkA, blkB, openUnres.Edges)
	}
	if len(openUnres.Trains) != 1 || openUnres.Trains[0].Ready || !slices.Contains(openUnres.Trains[0].Nodes, blkA) {
		t.Fatalf("expected blocked train T-blk containing %s, got %+v", blkA, openUnres.Trains)
	}
	// Resolve blkA via Follows -> blkA disappears from open=true nodes and trains!
	_ = envBlk.mustEnqueue("r9-blk-res", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-blk", "BlkRes", "u"
		r.Follows = blkA
	})
	openRes, err := envBlk.c.dagSnapshot(url.Values{"board": []string{"A"}, "open": []string{"true"}})
	if err != nil {
		t.Fatal(err)
	}
	if hasNode(openRes, blkA) {
		t.Fatalf("expected resolved blocker %s excluded from dag?open=true, got nodes=%+v", blkA, openRes.Nodes)
	}

	// 4. Manual PATCH state=完成 after reopenDAGRegression clears stale LastError and RetryHeld.
	envRe := newQCEnv(t, t.TempDir())
	reID := envRe.mustEnqueue("r9-reopen-clear", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-re", "ReClear", "u"
		r.Stage = queueStageSoloVerified
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb2222")
	})
	if _, st, err := envRe.c.patch(reID, mustPatchReq(t, map[string]any{
		"state":    queueStatusDone,
		"evidence": []string{"verified"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("mark reID done: st=%d err=%v", st, err)
	}
	if got, st, err := envRe.c.patch(reID, mustPatchReq(t, map[string]any{
		"stage":  queueStageReviewLoop,
		"reason": "ejected for conflict",
	})); err != nil || st != http.StatusOK || !got.RetryHeld || got.LastError == "" {
		t.Fatalf("regress reID: st=%d err=%v got=%+v", st, err, got)
	}
	gotDone, st, err := envRe.c.patch(reID, mustPatchReq(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "cccc3333"),
		"state":         queueStatusDone,
		"evidence":      []string{"re-verified"},
	}))
	if err != nil || st != http.StatusOK || gotDone.RetryHeld || gotDone.LastError != "" {
		t.Fatalf("expected RetryHeld=false and LastError='' after manual re-completion, got st=%d err=%v RetryHeld=%v LastError=%q",
			st, err, gotDone.RetryHeld, gotDone.LastError)
	}

	// 5. withQueueGitCeiling skips empty/whitespace roots.
	ctxEmpty := withQueueGitCeiling(context.Background(), []string{"", "   "})
	if v, ok := ctxEmpty.Value(queueGitCeilingKey{}).(string); ok && v != "" {
		t.Fatalf("expected empty ceiling when roots are whitespace-only, got %q", v)
	}
}

func TestQueueDAGRound10Fixes(t *testing.T) {
	mustPatchReq := func(t *testing.T, v any) queuePatchRequest {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var req queuePatchRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		return req
	}
	src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}

	// 1 & 2. topoSortIDs & dagPrecheck handle transitive deps through external intermediate nodes (A -> M -> C with C.Seq < A.Seq).
	envTr := newQCEnv(t, t.TempDir())
	idC := envTr.mustEnqueue("r10-c", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-tr", "NodeC", "u"
		r.Stage = queueStageImpl
		r.Source = src
	})
	idA := envTr.mustEnqueue("r10-a", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("B"), "L-tr", "NodeA", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
		r.TrainID = "T-trans"
		r.RepoRef = &queueRepoRef{Repo: "goodputai/repo1", HeadBranch: "feat/a", BaseBranch: "main", HeadSHA: "aaaa1111"}
		r.Source = src
	})
	if _, st, err := envTr.c.patch(idA, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"ok"}})); err != nil || st != http.StatusOK {
		t.Fatalf("mark A done: st=%d err=%v", st, err)
	}
	// Intermediate M is outside TrainID="T-trans" and on Board="A".
	idM := envTr.mustEnqueue("r10-m", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-other", "NodeM", "u"
		r.Stage = queueStageAligned
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb2222")
		r.LinearOrder = []string{idA}
		r.Source = src
	})
	if _, st, err := envTr.c.patch(idM, mustPatchReq(t, map[string]any{"state": queueStatusDone, "evidence": []string{"ok"}})); err != nil || st != http.StatusOK {
		t.Fatalf("mark M done: st=%d err=%v", st, err)
	}
	if _, st, err := envTr.c.patch(idC, mustPatchReq(t, map[string]any{
		"stage":         queueStageSoloVerified,
		"solo_evidence": fullSoloEvidence("11111111", "cccc3333"),
		"linear_order":  []string{idM},
		"train_id":      "T-trans",
		"repo_ref":      map[string]any{"repo": "goodputai/repo1", "head_branch": "feat/c", "base_branch": "feat/a", "head_sha": "cccc3333"},
	})); err != nil || st != http.StatusOK {
		t.Fatalf("patch C: st=%d err=%v", st, err)
	}
	// Explicit train T-trans must order [A, C] (HeadID=A, TailID=C) despite C.Seq < A.Seq.
	trains, err := envTr.c.trainSnapshots(url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	if len(trains) != 1 || !slices.Equal(trains[0].Nodes, []string{idA, idC}) || trains[0].HeadID != idA || trains[0].TailID != idC {
		t.Fatalf("expected train [A, C] with HeadID=%s TailID=%s, got %+v", idA, idC, trains)
	}
	// Board-wide precheck on Board="B" (M is on Board="A") must also order [A, C].
	repBoard, st, err := envTr.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{Board: "B"})
	if err != nil || st != http.StatusOK {
		t.Fatalf("board precheck failed: st=%d err=%v", st, err)
	}
	if !slices.Equal(repBoard.OrderedIDs, []string{idA, idC}) {
		t.Fatalf("expected board-wide precheck OrderedIDs=[%s, %s], got %v", idA, idC, repBoard.OrderedIDs)
	}
	// Explicit inverted item_ids=[C, A] must emit ERR_ORDER_INVERSION via transitive A -> M -> C.
	repInv, st, err := envTr.c.dagPrecheck(context.Background(), queueDAGPrecheckRequest{ItemIDs: []string{idC, idA}})
	if err != nil || st != http.StatusOK {
		t.Fatalf("inverted precheck failed: st=%d err=%v", st, err)
	}
	foundTransInv := false
	for _, f := range repInv.Findings {
		if f.Code == "ERR_ORDER_INVERSION" && f.ItemID == idC {
			foundTransInv = true
		}
	}
	if !foundTransInv {
		t.Fatalf("expected ERR_ORDER_INVERSION on %s for transitive A->M->C, got findings=%+v", idC, repInv.Findings)
	}

	// 3. finishWakeWithViewsLocked wakes Source on soloGateReverted even when WakeSourceOnFinish=false.
	envGate := newQCEnv(t, t.TempDir())
	gateID := envGate.mustEnqueue("r10-gate-nosub", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-gate", "GateWake", "u"
		r.Stage = queueStageImpl
		r.Source = src
		r.WakeSourceOnFinish = false
	})
	nowGate := envGate.c.now()
	envGate.c.mu.Lock()
	itG := envGate.c.items[gateID]
	itG.Status = queueStatusRunning
	itG.Attempt = "1"
	itG.TurnID = "t-g-1"
	itG.DispatchedAt = &nowGate
	envGate.c.mu.Unlock()
	if st, err := envGate.c.report(gateID, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-g-1", Status: queueReportDone,
		FirstLine: "implemented locally", Tail: "implemented locally",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report gate done: st=%d err=%v", st, err)
	}
	envGate.c.mu.Lock()
	foundGateWake := false
	for _, it := range envGate.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+gateID+":1:solo_gate:") {
			foundGateWake = true
		}
	}
	envGate.c.mu.Unlock()
	if !foundGateWake {
		t.Fatalf("expected soloGateReverted to wake Source even when WakeSourceOnFinish=false")
	}

	// 4. Cancelling linear_order predecessor skips already-resolved blocked DAG downstream.
	envCan := newQCEnv(t, t.TempDir())
	canPred := envCan.mustEnqueue("r10-can-pred", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "Pred", "u"
		r.Stage = queueStageImpl
		r.Source = src
	})
	canDown := envCan.mustEnqueue("r10-can-down", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "Down", "u"
		r.Stage = queueStageImpl
		r.LinearOrder = []string{canPred}
		r.Source = src
	})
	nowCan := envCan.c.now()
	envCan.c.mu.Lock()
	envCan.c.items[canDown].Status = queueStatusRunning
	envCan.c.items[canDown].Attempt = "1"
	envCan.c.items[canDown].TurnID = "t-can-1"
	envCan.c.items[canDown].DispatchedAt = &nowCan
	envCan.c.mu.Unlock()
	if st, err := envCan.c.report(canDown, "finished", queueTurnReport{
		Attempt: "1", TurnID: "t-can-1", Status: queueReportDone,
		FirstLine: "【阻塞】broken env", Tail: "【阻塞】broken env",
	}); err != nil || st != http.StatusOK {
		t.Fatalf("report blocked on canDown: st=%d err=%v", st, err)
	}
	_ = envCan.mustEnqueue("r10-can-follow", func(r *queueEnqueueRequest) {
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-can", "Follow", "u"
		r.Stage = queueStageImpl
		r.Follows = canDown
		r.Source = src
	})
	if _, st, err := envCan.c.cancel(canPred, "dropped"); err != nil || st != http.StatusOK {
		t.Fatalf("cancel canPred: st=%d err=%v", st, err)
	}
	envCan.c.mu.Lock()
	for _, it := range envCan.c.items {
		if it.Kind == queueKindCompletion && strings.HasPrefix(it.IdempotencyKey, "cb:"+canDown+":linear-order-cancelled:") {
			envCan.c.mu.Unlock()
			t.Fatalf("resolved blocked downstream %s must not receive linear-order-cancelled wake, got %+v", canDown, it)
		}
	}
	envCan.c.mu.Unlock()
}

func TestQueueDAGDefaultTerminalWindowAndMergedRefresh(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	tenDaysAgo := now.Add(-10 * 24 * time.Hour)
	env.c.now = func() time.Time { return now }

	// 1. Active DAG item (Status=完成, Stage=solo_verified) older than 7d must stay visible
	//    under default terminal window for default list, ?train_id=, and ?stage=.
	activeID := env.mustEnqueue("dag-win-active", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-win", "ActiveSolo", "u"
		r.Stage = queueStageSoloVerified
		r.TrainID = "T-win"
		r.SoloEvidence = fullSoloEvidence("11111111", "aaaa1111")
	})
	oldMergedID := env.mustEnqueue("dag-win-old-merged", func(r *queueEnqueueRequest) {
		r.Instance, r.Project, r.SessionKey, r.Prompt = "", "", "", ""
		r.Board, r.Line, r.Title, r.Owner = boardPtr("A"), "L-win", "OldMerged", "u"
		r.Stage = queueStageMerged
		r.TrainID = "T-win"
		r.SoloEvidence = fullSoloEvidence("11111111", "bbbb2222")
	})
	for _, id := range []string{activeID, oldMergedID} {
		if _, st, err := env.c.patch(id, queuePatchRequest{
			State:    queueStatusDone,
			Evidence: []string{"done"},
		}); err != nil || st != http.StatusOK {
			t.Fatalf("mark %s done: st=%d err=%v", id, st, err)
		}
		env.c.mu.Lock()
		env.c.items[id].CreatedAt = tenDaysAgo
		tOld := tenDaysAgo
		env.c.items[id].FinishedAt = &tOld
		env.c.mu.Unlock()
	}

	hasID := func(items []*queueItem, target string) bool {
		for _, it := range items {
			if it.ID == target {
				return true
			}
		}
		return false
	}

	defaultItems, err := env.c.list(url.Values{"board": {"A"}, "train_id": {"T-win"}})
	if err != nil {
		t.Fatalf("list default train: %v", err)
	}
	if !hasID(defaultItems, activeID) {
		t.Fatalf("expected active unmerged DAG item %s (>7d) to stay visible under default window", activeID)
	}
	if hasID(defaultItems, oldMergedID) {
		t.Fatalf("expected old merged DAG item %s (>7d) to be pruned under default window", oldMergedID)
	}

	allItems, err := env.c.list(url.Values{"board": {"A"}, "train_id": {"T-win"}, "all": {"true"}})
	if err != nil {
		t.Fatalf("list all=true: %v", err)
	}
	if !hasID(allItems, activeID) || !hasID(allItems, oldMergedID) {
		t.Fatalf("expected all=true to return both active and old merged DAG items")
	}

	// 2. Promoting the >7d solo_verified DAG item to stage=merged via dagOnlyPatch must
	//    refresh FinishedAt to now so it stays visible immediately after merge.
	mergedStage := queueStageMerged
	promoted, st, err := env.c.patch(activeID, queuePatchRequest{
		Stage:    &mergedStage,
		Evidence: []string{"merged PR"},
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("promote active DAG item to merged: st=%d err=%v", st, err)
	}
	if promoted.FinishedAt == nil || !promoted.FinishedAt.Equal(now) {
		t.Fatalf("expected FinishedAt refreshed to %v on stage=merged, got %v", now, promoted.FinishedAt)
	}
	mergedItems, err := env.c.list(url.Values{"board": {"A"}, "stage": {queueStageMerged}})
	if err != nil {
		t.Fatalf("list stage=merged: %v", err)
	}
	if !hasID(mergedItems, activeID) {
		t.Fatalf("expected freshly merged DAG item %s to remain visible in default stage=merged list", activeID)
	}
	if hasID(mergedItems, oldMergedID) {
		t.Fatalf("expected >7d merged DAG item %s to stay pruned in default stage=merged list", oldMergedID)
	}
}
