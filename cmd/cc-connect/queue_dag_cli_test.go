package main

import (
	"bytes"
	"net"
	"strings"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

func startTestQueueCenterCLI(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	dataDir := t.TempDir()
	api, err := core.NewAPIServer(dataDir)
	if err != nil {
		t.Fatalf("NewAPIServer: %v", err)
	}
	if err := api.StartQueueCenter(core.QueueCenterConfig{
		Address:  addr,
		Instance: "test-center",
	}, dataDir); err != nil {
		t.Fatalf("StartQueueCenter: %v", err)
	}
	t.Cleanup(func() { api.Stop() })
	return "http://" + addr
}

func runQueueCLI(center string, args ...string) (string, error) {
	var buf bytes.Buffer
	full := append([]string{args[0], "--center", center}, args[1:]...)
	err := queueCommand(full, &buf)
	return buf.String(), err
}

func TestQueueCLIDAGWorkflow(t *testing.T) {
	center := startTestQueueCenterCLI(t)

	// 1. Add item A in impl stage on train T-cli
	outA, err := runQueueCLI(center, "add", "--board", "A", "--line", "CLI-L1", "--item", "PR A", "--owner", "alice", "--by", "tester",
		"--stage", "impl", "--train", "T-cli")
	if err != nil {
		t.Fatalf("queue add A failed: %v\n%s", err, outA)
	}
	idA := strings.TrimSpace(outA)
	if idA == "" {
		t.Fatalf("expected non-empty item ID for A, got %q", outA)
	}

	// 2. Negative control: promoting A to solo_verified without evidence must fail with evidence gate error
	if _, err := runQueueCLI(center, "move", "--board", "A", "--id", idA, "--stage", "solo_verified"); err == nil || !strings.Contains(err.Error(), "solo_evidence") {
		t.Fatalf("expected move to solo_verified without evidence to fail with solo_evidence error, got: %v", err)
	}

	// 3. Promote A to solo_verified with complete evidence slots
	if out, err := runQueueCLI(center, "move", "--board", "A", "--id", idA,
		"--stage", "solo_verified",
		"--base-sha", "aaaa1111",
		"--head-sha", "bbbb2222",
		"--review-url", "https://github.com/goodputai/test/pull/1#issuecomment-1",
		"--ppu-run-id", "run-cli-01",
		"--repo", "goodputai/test", "--pr", "1", "--base-branch", "main", "--head-branch", "feat/a"); err != nil {
		t.Fatalf("move A solo_verified failed: %v\n%s", err, out)
	}

	// 4. Add doc-only item B with linear_order on A directly at solo_verified (no ppu_run_id needed)
	outB, err := runQueueCLI(center, "add", "--board", "A", "--line", "CLI-L1", "--item", "Doc PR B", "--owner", "bob", "--by", "tester",
		"--stage", "solo_verified", "--doc-only", "--train", "T-cli", "--linear-order", idA,
		"--base-sha", "bbbb2222", "--head-sha", "cccc3333",
		"--review-url", "https://github.com/goodputai/test/pull/2#issuecomment-1")
	if err != nil {
		t.Fatalf("queue add B failed: %v\n%s", err, outB)
	}
	idB := strings.TrimSpace(outB)
	if idB == "" {
		t.Fatalf("expected non-empty item ID for B, got %q", outB)
	}

	// 5. `queue list --stage solo_verified --train T-cli`
	outList, err := runQueueCLI(center, "list", "--board", "A", "--stage", "solo_verified", "--train", "T-cli")
	if err != nil {
		t.Fatalf("queue list failed: %v\n%s", err, outList)
	}
	if !strings.Contains(outList, idA) || !strings.Contains(outList, idB) {
		t.Fatalf("list output missing items: %s", outList)
	}

	// 6. `queue dag --board A` prints real state (待办/solo_verified), (explicit), tail
	outDAG, err := runQueueCLI(center, "dag", "--board", "A")
	if err != nil {
		t.Fatalf("queue dag failed: %v\n%s", err, outDAG)
	}
	if !strings.Contains(outDAG, "Nodes (2):") || !strings.Contains(outDAG, "[待办/solo_verified]") ||
		!strings.Contains(outDAG, "Trains (1):") || !strings.Contains(outDAG, "T-cli (explicit)") {
		t.Fatalf("unexpected dag output:\n%s", outDAG)
	}

	// 7. `queue trains --ready` prints (explicit) rather than (auto) and real tail/ready fields
	outTrains, err := runQueueCLI(center, "trains", "--board", "A", "--ready")
	if err != nil {
		t.Fatalf("queue trains failed: %v\n%s", err, outTrains)
	}
	if !strings.Contains(outTrains, "T-cli (explicit)") || !strings.Contains(outTrains, "ready=true") || !strings.Contains(outTrains, "tail="+idB) {
		t.Fatalf("unexpected trains output:\n%s", outTrains)
	}

	// 7b. Partial `queue move` updating only --head-sha and --stage aligned merges solo_evidence AND keeps repo_ref.head_sha synced!
	if out, err := runQueueCLI(center, "move", "--board", "A", "--id", idA, "--stage", "aligned", "--head-sha", "dddd4444"); err != nil {
		t.Fatalf("partial move A to aligned with --head-sha failed: %v\n%s", err, out)
	}

	// 8. `queue precheck --train T-cli` passes cleanly (no ERR_EVIDENCE_HEAD_DRIFT after partial --head-sha update!)
	outPre, err := runQueueCLI(center, "precheck", "--train", "T-cli")
	if err != nil {
		t.Fatalf("queue precheck failed: %v\n%s", err, outPre)
	}
	if !strings.Contains(outPre, "precheck [PASS]") {
		t.Fatalf("unexpected precheck output:\n%s", outPre)
	}

	// 9. Negative control: `queue precheck --items B,A` returns non-zero exit (order inversion)
	outInv, err := runQueueCLI(center, "precheck", "--items", idB+","+idA)
	if err == nil || !strings.Contains(outInv, "ERR_ORDER_INVERSION") {
		t.Fatalf("expected ERR_ORDER_INVERSION failure, got err=%v out=\n%s", err, outInv)
	}

	// 10. Negative control: negative --pr rejected cleanly
	if _, err := runQueueCLI(center, "move", "--board", "A", "--id", idA, "--pr", "-1"); err == nil || !strings.Contains(err.Error(), "--pr must be >= 0") {
		t.Fatalf("expected --pr -1 to fail validation, got: %v", err)
	}
}
