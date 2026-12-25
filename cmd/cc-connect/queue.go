package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type queueCommandItem struct {
	ID, State, Result, Board, Line, Title, Due, Owner, Prompt string
	Seq                                                       int64
	Executor                                                  *struct{}       `json:"executor"`
	LastError                                                 string          `json:"last_error"`
	ResolvedBy                                                string          `json:"resolved_by"`
	Stalled                                                   bool            `json:"stalled"`
	Stage                                                     string          `json:"stage,omitempty"`
	TrainID                                                   string          `json:"train_id,omitempty"`
	RepoRef                                                   json.RawMessage `json:"repo_ref,omitempty"`
}

func (it queueCommandItem) displayStatus() string {
	var base string
	if it.Stalled {
		base = it.State + "/疑似卡死"
	} else {
		base = core.QueueDisplayStatus(it.State, it.Executor != nil, it.LastError, it.Result, it.ResolvedBy)
	}
	if it.Stage != "" {
		base += " stage=" + it.Stage
	}
	if it.TrainID != "" {
		base += " train=" + it.TrainID
	}
	return base
}

type queueCommandClient struct {
	http   *http.Client
	origin string
}

func newQueueCommandClient(center string) (*queueCommandClient, error) {
	addr, err := url.Parse(center)
	if err != nil || addr.Host == "" || addr.User != nil ||
		(addr.Scheme != "http" && addr.Scheme != "https") ||
		(addr.Path != "" && addr.Path != "/") || addr.RawQuery != "" || addr.Fragment != "" {
		return nil, errors.New("set CCQ_CENTER or --center to the queue HTTP(S) origin")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	client := &http.Client{Transport: transport, Timeout: 40 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &queueCommandClient{client, strings.TrimSuffix(addr.String(), "/")}, nil
}

func (c *queueCommandClient) call(method, path string, payload any) (json.RawMessage, error) {
	return c.callPath(method, "/v1/queue/"+path, payload)
}

func (c *queueCommandClient) callPath(method, path string, payload any) (json.RawMessage, error) {
	var data []byte
	var err error
	if payload != nil {
		if data, err = json.Marshal(payload); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequest(method, c.origin+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("queue HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var raw json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func (c *queueCommandClient) itemOnBoard(path, id, board string) (queueCommandItem, error) {
	var item queueCommandItem
	raw, err := c.call(http.MethodGet, path, nil)
	if err != nil {
		return item, err
	}
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, err
	}
	if item.Board != board {
		return item, fmt.Errorf("item %s is on board %q", id, item.Board)
	}
	return item, nil
}

func runQueue(args []string) {
	if err := queueCommand(args, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type queueRotateOptions struct{ center, instance string }

func newQueueRotateClient(center string) (*queueCommandClient, error) {
	c, err := newQueueCommandClient(center)
	if err != nil {
		return nil, err
	}
	c.http.Timeout = 50 * time.Second
	return c, nil
}

func queueRotateCommand(args []string, out io.Writer) error {
	var fleet queueRotateOptions
	opts, err := parseRotationArgs(args, &fleet)
	if err != nil {
		return err
	}
	client, err := newQueueRotateClient(fleet.center)
	if err != nil {
		return err
	}
	payload := struct {
		Instance string `json:"instance"`
		core.RotateRequest
	}{fleet.instance, opts.Request}
	raw, err := client.callPath(http.MethodPost, "/v1/fleet/rotate", payload)
	if err != nil {
		return err
	}
	if opts.JSON {
		_, err = fmt.Fprintln(out, string(raw))
		return err
	}
	var op core.RotationOperation
	if err = json.Unmarshal(raw, &op); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s target=%s request_id=%s\n", op.Status, op.TargetID, op.RequestID)
	return err
}

func queueCommand(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(out, "Usage: cc-connect queue rotate|add|move|cancel|due|list|bottleneck|dag|trains|precheck [flags]")
		fmt.Fprintln(out, "       cc-connect queue cancel <q_ID> --reason <reason> [--center URL] [--board BOARD]")
		return nil
	}
	cmd := args[0]
	if cmd == "rotate" {
		return queueRotateCommand(args[1:], out)
	}
	f := flag.NewFlagSet("cc-connect queue "+cmd, flag.ContinueOnError)
	board := f.String("board", "", "board name (A, B or DH)")
	center := f.String("center", os.Getenv("CCQ_CENTER"), "queue center HTTP(S) origin")
	var id, title, line, owner, by, due, source, waiting, priority, follows, state, evidence, reason, idem, terminalSince string
	var instance, project, session, prompt string
	var stage, linearOrder, trainID, baseSHA, headSHA, reviewURL, ppuRunID, ppuCluster string
	var repoName, prURL, baseBranch, headBranch string
	var precheckItems, repoDir, repoDirsCSV string
	var prNumber int
	var open, overdue, allItems, readyOnly, docOnly, checkGH, requireStacked, jsonOutput bool
	var limit int
	switch cmd {
	case "add":
		f.StringVar(&title, "item", "", "item title")
		f.StringVar(&line, "line", "", "work line")
		f.StringVar(&owner, "owner", "", "item owner")
		f.StringVar(&by, "by", "", "who registered the item")
		f.StringVar(&source, "source", "", "source link or reference")
		f.StringVar(&priority, "priority", "", "priority P0 through P3")
		f.StringVar(&follows, "follows", "", "completed blocker this item resolves")
		f.StringVar(&idem, "idempotency-key", "", "reuse this key when retrying an add")
		f.StringVar(&due, "due", "", "due date (Beijing YYYY-MM-DD HH:MM or RFC3339)")
		f.StringVar(&waiting, "waiting", "", "hard dependency IDs, comma-separated")
	case "move":
		f.StringVar(&id, "id", "", "item ID")
		f.StringVar(&state, "to", "", "new state (待办, 进行中, 完成 or 取消)")
		f.StringVar(&evidence, "evidence", "", "completion evidence or cancellation reason")
		f.StringVar(&waiting, "waiting", "", "hard dependency IDs, comma-separated")
	case "cancel":
		f.StringVar(&reason, "reason", "", "why the item is being cancelled (required)")
	case "due":
		f.StringVar(&id, "id", "", "item ID")
		f.StringVar(&due, "due", "", "new due date (Beijing YYYY-MM-DD HH:MM or RFC3339)")
		f.StringVar(&reason, "reason", "", "reason for changing the due date")
	case "list", "bottleneck":
		f.StringVar(&line, "line", "", "filter by work line")
		f.StringVar(&state, "state", "", "filter by state")
		f.BoolVar(&jsonOutput, "json", false, "print JSON")
		if cmd == "list" {
			f.StringVar(&stage, "stage", "", "filter by DAG stage")
			f.StringVar(&trainID, "train", "", "filter by train ID")
			f.BoolVar(&open, "open", false, "show open items")
			f.BoolVar(&overdue, "overdue", false, "show overdue open items")
			f.BoolVar(&allItems, "all", false, "include closed items older than the default time window")
			f.StringVar(&terminalSince, "terminal-since", "", "include closed items finished at or after RFC3339 timestamp")
		} else {
			f.IntVar(&limit, "limit", 10, "maximum number of bottlenecks")
		}
	case "dag":
		f.StringVar(&line, "line", "", "filter by work line")
		f.BoolVar(&open, "open", false, "show open items only")
		f.BoolVar(&jsonOutput, "json", false, "print JSON")
	case "trains":
		f.StringVar(&line, "line", "", "filter by work line")
		f.BoolVar(&readyOnly, "ready", false, "show ready trains only")
		f.BoolVar(&jsonOutput, "json", false, "print JSON")
	case "precheck":
		f.StringVar(&trainID, "train", "", "train ID to precheck")
		f.StringVar(&precheckItems, "items", "", "item IDs to precheck, comma-separated")
		f.StringVar(&repoDir, "repo-dir", "", "local git repository path for 0-token checks")
		f.StringVar(&repoDirsCSV, "repo-dirs", "", "comma-separated owner/repo=/path mappings for multi-repo trains")
		f.BoolVar(&requireStacked, "require-stacked", false, "require consecutive PRs to already be stacked ancestors")
		f.BoolVar(&checkGH, "check-gh", false, "also query gh pr view for live PR/CI checks")
		f.BoolVar(&jsonOutput, "json", false, "print JSON")
	default:
		return fmt.Errorf("unknown queue command %q", cmd)
	}
	if cmd == "add" || cmd == "move" {
		f.StringVar(&instance, "instance", "", "executor instance")
		f.StringVar(&project, "project", "", "executor project")
		f.StringVar(&session, "session", "", "executor session key")
		f.StringVar(&prompt, "prompt", "", "instructions to send to the executor")
		f.StringVar(&stage, "stage", "", "DAG stage (impl|review_loop|solo_test|solo_verified|aligned|merged)")
		f.BoolVar(&docOnly, "doc-only", false, "doc-only PR (exempts ppu_run_id evidence slot)")
		f.StringVar(&linearOrder, "linear-order", "", "linear_order predecessor IDs, comma-separated")
		f.StringVar(&trainID, "train", "", "explicit train ID")
		f.StringVar(&baseSHA, "base-sha", "", "solo evidence / repo base SHA")
		f.StringVar(&headSHA, "head-sha", "", "solo evidence / repo head SHA")
		f.StringVar(&reviewURL, "review-url", "", "solo evidence dual-review URL")
		f.StringVar(&ppuRunID, "ppu-run-id", "", "solo evidence PPU1.1 run ID")
		f.StringVar(&ppuCluster, "ppu-cluster", "", "solo evidence PPU cluster")
		f.StringVar(&repoName, "repo", "", "GitHub repo (owner/repo)")
		f.IntVar(&prNumber, "pr", 0, "PR number")
		f.StringVar(&prURL, "pr-url", "", "PR URL")
		f.StringVar(&baseBranch, "base-branch", "", "PR base branch")
		f.StringVar(&headBranch, "head-branch", "", "PR head branch")
	}
	if cmd == "cancel" {
		var err error
		if id, err = parseQueueCancel(f, args[1:]); err != nil {
			return err
		}
		if len(id) <= len("q_") || !strings.HasPrefix(id, "q_") ||
			strings.Trim(id, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != "" {
			return errors.New("queue cancel requires a valid <q_ID>")
		}
		if reason = strings.TrimSpace(reason); reason == "" {
			return errors.New("--reason is required")
		}
	} else {
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 {
			return fmt.Errorf("unexpected argument %q", f.Arg(0))
		}
	}
	if prNumber < 0 {
		return errors.New("--pr must be >= 0")
	}
	if *board == "" && cmd != "bottleneck" && cmd != "cancel" && cmd != "dag" && cmd != "trains" && cmd != "precheck" {
		return errors.New("--board is required")
	}
	var executor map[string]string
	if instance != "" || project != "" || session != "" {
		if instance == "" || project == "" || session == "" {
			return errors.New("--instance, --project and --session must be supplied together")
		}
		executor = map[string]string{"instance": instance, "project": project, "session_key": session}
	}
	client, err := newQueueCommandClient(*center)
	if err != nil {
		return err
	}

	switch cmd {
	case "add":
		if strings.TrimSpace(title) == "" || line == "" || owner == "" || by == "" {
			return errors.New("--item, --line, --owner and --by are required")
		}
		if idem == "" {
			idem = "board:" + rand.Text()
		}
		body := map[string]any{"idempotency_key": idem, "board": *board, "title": title,
			"line": line, "owner": owner, "by": by, "due": due, "source_ref": source,
			"priority": priority, "follows": follows}
		if executor != nil {
			body["executor"] = executor
			if prompt == "" {
				prompt = title
			}
			body["prompt"] = prompt
		}
		if waiting != "" {
			body["waits_on"] = queueCommandWaits(waiting)
		}
		if strings.TrimSpace(stage) != "" {
			body["stage"] = strings.TrimSpace(stage)
		}
		if docOnly {
			body["doc_only"] = true
		}
		if linearOrder != "" {
			body["linear_order"] = queueCommandWaits(linearOrder)
		}
		if strings.TrimSpace(trainID) != "" {
			body["train_id"] = strings.TrimSpace(trainID)
		}
		if ev := queueCommandSoloEvidence(baseSHA, headSHA, reviewURL, ppuRunID, ppuCluster); ev != nil {
			body["solo_evidence"] = ev
		}
		if ref := queueCommandRepoRef(repoName, prNumber, prURL, baseBranch, headBranch, baseSHA, headSHA, false); ref != nil {
			body["repo_ref"] = ref
		}
		raw, err := client.call(http.MethodPost, "items", body)
		if err != nil {
			return err
		}
		var item queueCommandItem
		if err := json.Unmarshal(raw, &item); err != nil {
			return err
		}
		fmt.Fprintln(out, item.ID)
		return nil
	case "cancel":
		path := "items/" + url.PathEscape(id)
		if *board != "" {
			if _, err := client.itemOnBoard(path, id, *board); err != nil {
				return err
			}
		}
		if _, err := client.call(http.MethodPost, path+"/cancel", map[string]string{"reason": reason}); err != nil {
			return err
		}
		fmt.Fprintln(out, id)
		return nil
	case "move", "due":
		if id == "" {
			return errors.New("--id is required")
		}
		path := "items/" + url.PathEscape(id)
		prior, err := client.itemOnBoard(path, id, *board)
		if err != nil {
			return err
		}
		body := map[string]any{}
		if cmd == "move" {
			visited := map[string]bool{}
			f.Visit(func(v *flag.Flag) {
				visited[v.Name] = true
			})
			if state != "" {
				body["state"] = state
			}
			if evidence != "" {
				body["evidence"] = []string{evidence}
			}
			if visited["waiting"] {
				body["waits_on"] = queueCommandWaits(waiting)
			}
			if visited["stage"] {
				body["stage"] = strings.TrimSpace(stage)
			}
			if visited["doc-only"] {
				body["doc_only"] = docOnly
			}
			if visited["linear-order"] {
				body["linear_order"] = queueCommandWaits(linearOrder)
			}
			if visited["train"] {
				body["train_id"] = strings.TrimSpace(trainID)
			}
			if ev := queueCommandSoloEvidence(baseSHA, headSHA, reviewURL, ppuRunID, ppuCluster); ev != nil {
				body["solo_evidence"] = ev
			}
			hasPriorRepoRef := len(prior.RepoRef) > 0 && strings.TrimSpace(string(prior.RepoRef)) != "null"
			if ref := queueCommandRepoRef(repoName, prNumber, prURL, baseBranch, headBranch, baseSHA, headSHA, hasPriorRepoRef); ref != nil {
				body["repo_ref"] = ref
			}
			if executor != nil {
				body["executor"] = executor
			}
			if prompt != "" {
				body["prompt"] = prompt
			}
			if len(body) == 0 {
				return errors.New("--to or at least one DAG update flag is required")
			}
		} else {
			if strings.TrimSpace(due) == "" || strings.TrimSpace(reason) == "" {
				return errors.New("--due and --reason are required")
			}
			body["due"], body["reason"] = due, reason
		}
		if _, err := client.call(http.MethodPatch, path, body); err != nil {
			return err
		}
		if cmd == "move" {
			if state != "" {
				fmt.Fprintf(out, "%s %s -> %s\n", id, prior.State, state)
			} else if strings.TrimSpace(stage) != "" {
				fmt.Fprintf(out, "%s stage %s -> %s\n", id, prior.Stage, strings.TrimSpace(stage))
			} else {
				fmt.Fprintf(out, "%s updated\n", id)
			}
		} else {
			fmt.Fprintf(out, "%s 截止 %s -> %s（%s）\n", id, prior.Due, due, reason)
		}
		return nil
	case "dag":
		return queueCommandDAG(out, client, *board, line, open, jsonOutput)
	case "trains":
		return queueCommandTrains(out, client, *board, line, readyOnly, jsonOutput)
	case "precheck":
		return queueCommandPrecheck(out, client, *board, trainID, precheckItems, repoDir, repoDirsCSV, requireStacked, checkGH, jsonOutput)
	}
	q := url.Values{"board": {*board}, "line": {line}, "state": {state}, "view": {"summary"}}
	if cmd == "list" {
		if allItems && strings.TrimSpace(terminalSince) != "" {
			return errors.New("cannot combine --all with --terminal-since")
		}
		if stage != "" {
			q.Set("stage", stage)
		}
		if trainID != "" {
			q.Set("train_id", trainID)
		}
		q.Set("open", strconv.FormatBool(open))
		q.Set("overdue", strconv.FormatBool(overdue))
		if allItems {
			q.Set("all", "true")
		}
		if ts := strings.TrimSpace(terminalSince); ts != "" {
			q.Set("terminal_since", ts)
		}
		return queueCommandList(out, client, q, jsonOutput)
	}
	q.Set("limit", strconv.Itoa(limit))
	raw, err := client.call(http.MethodGet, "bottleneck?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	if jsonOutput {
		fmt.Fprintln(out, string(raw))
		return nil
	}
	var rows []struct {
		Item   queueCommandItem
		Reason string
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		return err
	}
	for _, row := range rows {
		fmt.Fprintf(out, "%s [%s] %s %s | %s\n", row.Item.ID, row.Item.displayStatus(), row.Item.Line, row.Item.Title, row.Reason)
	}
	return nil
}

// parseQueueCancel allows flag parsing to resume once after the item ID.
func parseQueueCancel(f *flag.FlagSet, args []string) (string, error) {
	var id string
	var haveID bool
	for len(args) > 0 {
		if err := f.Parse(args); err != nil {
			return "", err
		}
		rest := f.Args()
		if len(rest) == 0 {
			break
		}
		if haveID {
			return "", fmt.Errorf("unexpected argument %q", rest[0])
		}
		id, haveID = rest[0], true
		// All cancellation flags take one string value. Skip those values
		// when looking for a standalone end-of-flags marker.
		for i := 0; i < len(args)-len(rest); i++ {
			if args[i] == "--" {
				if len(rest) > 1 {
					return "", fmt.Errorf("unexpected argument %q", rest[1])
				}
				return id, nil
			}
			if !strings.Contains(args[i], "=") {
				i++
			}
		}
		args = rest[1:]
	}
	return id, nil
}

func queueCommandWaits(value string) []string {
	if strings.TrimSpace(value) == "" {
		return []string{}
	}
	ids := strings.Split(value, ",")
	for i := range ids {
		ids[i] = strings.TrimSpace(ids[i])
	}
	return ids
}

func queueCommandList(out io.Writer, client *queueCommandClient, q url.Values, jsonOutput bool) error {
	type row struct {
		item queueCommandItem
		raw  json.RawMessage
		due  time.Time
	}
	const pageLimit = 1000
	q.Set("view", "summary")
	q.Set("limit", strconv.Itoa(pageLimit))
	var all []row
	direction := ""
	var prevCursor int64
	for {
		raw, err := client.call(http.MethodGet, "items?"+q.Encode(), nil)
		if err != nil {
			return err
		}
		var records []json.RawMessage
		if err := json.Unmarshal(raw, &records); err != nil {
			return err
		}
		pageStart := len(all)
		for _, record := range records {
			var item queueCommandItem
			if err := json.Unmarshal(record, &item); err != nil {
				return err
			}
			due, _ := core.ParseQueueDue(item.Due)
			all = append(all, row{item, record, due})
		}
		if len(records) < pageLimit {
			break
		}
		firstSeq := all[pageStart].item.Seq
		lastSeq := all[len(all)-1].item.Seq
		if firstSeq == lastSeq {
			return errors.New("queue list returned invalid pagination cursor")
		}
		if firstSeq > lastSeq {
			if direction == "asc" || lastSeq <= 0 || (direction == "desc" && (firstSeq >= prevCursor || lastSeq >= prevCursor)) {
				return errors.New("queue list returned invalid descending pagination cursor")
			}
			direction = "desc"
			prevCursor = lastSeq
			q.Del("after")
			q.Set("before", strconv.FormatInt(lastSeq, 10))
		} else {
			if direction == "desc" || lastSeq <= 0 || (direction == "asc" && (firstSeq <= prevCursor || lastSeq <= prevCursor)) {
				return errors.New("queue list returned invalid ascending pagination cursor")
			}
			direction = "asc"
			prevCursor = lastSeq
			q.Del("before")
			q.Set("after", strconv.FormatInt(lastSeq, 10))
		}
	}
	sort.Slice(all, func(i, j int) bool {
		a, b := all[i], all[j]
		if a.due.Equal(b.due) {
			return a.item.ID < b.item.ID
		}
		return !a.due.IsZero() && (b.due.IsZero() || a.due.Before(b.due))
	})
	for _, row := range all {
		if jsonOutput {
			fmt.Fprintln(out, string(row.raw))
			continue
		}
		item := row.item
		fmt.Fprintf(out, "%s [%s] 截止 %s %s | %s | 负责人 %s\n", item.ID, item.displayStatus(), item.Due, item.Line, item.Title, item.Owner)
	}
	return nil
}

func queueCommandSoloEvidence(baseSHA, headSHA, reviewURL, ppuRunID, ppuCluster string) map[string]any {
	if strings.TrimSpace(baseSHA) == "" && strings.TrimSpace(headSHA) == "" &&
		strings.TrimSpace(reviewURL) == "" && strings.TrimSpace(ppuRunID) == "" &&
		strings.TrimSpace(ppuCluster) == "" {
		return nil
	}
	ev := map[string]any{}
	if v := strings.TrimSpace(baseSHA); v != "" {
		ev["base_sha"] = v
	}
	if v := strings.TrimSpace(headSHA); v != "" {
		ev["head_sha"] = v
	}
	if v := strings.TrimSpace(reviewURL); v != "" {
		ev["review_url"] = v
	}
	if v := strings.TrimSpace(ppuRunID); v != "" {
		ev["ppu_run_id"] = v
	}
	if v := strings.TrimSpace(ppuCluster); v != "" {
		ev["ppu_cluster"] = v
	}
	return ev
}

func queueCommandRepoRef(repo string, pr int, prURL, baseBranch, headBranch, baseSHA, headSHA string, includeSHAOnly bool) map[string]any {
	hasRepoFields := strings.TrimSpace(repo) != "" || pr != 0 || strings.TrimSpace(prURL) != "" ||
		strings.TrimSpace(baseBranch) != "" || strings.TrimSpace(headBranch) != ""
	hasSHAFields := strings.TrimSpace(baseSHA) != "" || strings.TrimSpace(headSHA) != ""
	if !hasRepoFields && (!includeSHAOnly || !hasSHAFields) {
		return nil
	}
	ref := map[string]any{}
	if v := strings.TrimSpace(repo); v != "" {
		ref["repo"] = v
	}
	if pr > 0 {
		ref["pr_number"] = pr
	}
	if v := strings.TrimSpace(prURL); v != "" {
		ref["pr_url"] = v
	}
	if v := strings.TrimSpace(baseBranch); v != "" {
		ref["base_branch"] = v
	}
	if v := strings.TrimSpace(headBranch); v != "" {
		ref["head_branch"] = v
	}
	if v := strings.TrimSpace(baseSHA); v != "" {
		ref["base_sha"] = v
	}
	if v := strings.TrimSpace(headSHA); v != "" {
		ref["head_sha"] = v
	}
	return ref
}

func queueCommandDAG(out io.Writer, client *queueCommandClient, board, line string, openOnly, jsonOutput bool) error {
	q := url.Values{}
	if board != "" {
		q.Set("board", board)
	}
	if line != "" {
		q.Set("line", line)
	}
	if openOnly {
		q.Set("open", "true")
	}
	raw, err := client.call(http.MethodGet, "dag?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	if jsonOutput {
		fmt.Fprintln(out, string(raw))
		return nil
	}
	var view struct {
		Nodes []struct {
			ID          string   `json:"id"`
			Line        string   `json:"line"`
			Title       string   `json:"title"`
			State       string   `json:"state"`
			Stage       string   `json:"stage"`
			TrainID     string   `json:"train_id"`
			HardDeps    []string `json:"hard_deps"`
			LinearOrder []string `json:"linear_order"`
			AlignReady  bool     `json:"align_ready"`
		} `json:"nodes"`
		Trains []struct {
			TrainID        string   `json:"train_id"`
			Implicit       bool     `json:"implicit"`
			Ready          bool     `json:"ready"`
			Nodes          []string `json:"nodes"`
			HeadID         string   `json:"head_id"`
			TailID         string   `json:"tail_id"`
			BlockedReasons []string `json:"blocked_reasons"`
		} `json:"trains"`
		IdleWarnings []struct {
			ItemID  string `json:"item_id"`
			Stage   string `json:"stage"`
			Message string `json:"message"`
		} `json:"idle_warnings"`
	}
	if err := json.Unmarshal(raw, &view); err != nil {
		return err
	}
	fmt.Fprintf(out, "Nodes (%d):\n", len(view.Nodes))
	for _, n := range view.Nodes {
		flags := ""
		if n.AlignReady {
			flags += " [ALIGN_READY]"
		}
		if n.TrainID != "" {
			flags += " train=" + n.TrainID
		}
		fmt.Fprintf(out, "  %s [%s/%s] %s | %s hard=%v linear=%v%s\n",
			n.ID, n.State, n.Stage, n.Line, n.Title, n.HardDeps, n.LinearOrder, flags)
	}
	if len(view.Trains) > 0 {
		fmt.Fprintf(out, "Trains (%d):\n", len(view.Trains))
		for _, tr := range view.Trains {
			kind := "explicit"
			if tr.Implicit {
				kind = "auto"
			}
			extra := ""
			if len(tr.BlockedReasons) > 0 {
				extra = fmt.Sprintf(" blocked=%v", tr.BlockedReasons)
			}
			fmt.Fprintf(out, "  %s (%s) [ready=%v] tail=%s nodes=%v%s\n",
				tr.TrainID, kind, tr.Ready, tr.TailID, tr.Nodes, extra)
		}
	}
	if len(view.IdleWarnings) > 0 {
		fmt.Fprintf(out, "IdleWarnings (%d):\n", len(view.IdleWarnings))
		for _, w := range view.IdleWarnings {
			fmt.Fprintf(out, "  %s [%s]: %s\n", w.ItemID, w.Stage, w.Message)
		}
	}
	return nil
}

func queueCommandTrains(out io.Writer, client *queueCommandClient, board, line string, readyOnly, jsonOutput bool) error {
	q := url.Values{}
	if board != "" {
		q.Set("board", board)
	}
	if line != "" {
		q.Set("line", line)
	}
	if readyOnly {
		q.Set("ready", "true")
	}
	raw, err := client.call(http.MethodGet, "trains?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	if jsonOutput {
		fmt.Fprintln(out, string(raw))
		return nil
	}
	var trains []struct {
		TrainID        string   `json:"train_id"`
		Implicit       bool     `json:"implicit"`
		Ready          bool     `json:"ready"`
		Nodes          []string `json:"nodes"`
		HeadID         string   `json:"head_id"`
		TailID         string   `json:"tail_id"`
		BlockedReasons []string `json:"blocked_reasons"`
	}
	if err := json.Unmarshal(raw, &trains); err != nil {
		return err
	}
	for _, tr := range trains {
		kind := "explicit"
		if tr.Implicit {
			kind = "auto"
		}
		extra := ""
		if len(tr.BlockedReasons) > 0 {
			extra = fmt.Sprintf(" blocked=%v", tr.BlockedReasons)
		}
		fmt.Fprintf(out, "%s (%s) [ready=%v] tail=%s nodes=%v%s\n",
			tr.TrainID, kind, tr.Ready, tr.TailID, tr.Nodes, extra)
	}
	return nil
}

func queueCommandPrecheck(out io.Writer, client *queueCommandClient, board, trainID, itemsCSV, repoDir, repoDirsCSV string, requireStacked, checkGH, jsonOutput bool) error {
	payload := map[string]any{
		"board":           strings.TrimSpace(board),
		"train_id":        strings.TrimSpace(trainID),
		"repo_dir":        strings.TrimSpace(repoDir),
		"require_stacked": requireStacked,
		"check_gh":        checkGH,
	}
	if strings.TrimSpace(repoDirsCSV) != "" {
		m := map[string]string{}
		for _, pair := range strings.Split(repoDirsCSV, ",") {
			pair = strings.TrimSpace(pair)
			if pair == "" {
				continue
			}
			k, v, ok := strings.Cut(pair, "=")
			if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
				return fmt.Errorf("invalid --repo-dirs entry %q (expected owner/repo=/path)", pair)
			}
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
		if len(m) > 0 {
			payload["repo_dirs"] = m
		}
	}
	if strings.TrimSpace(itemsCSV) != "" {
		payload["item_ids"] = queueCommandWaits(itemsCSV)
	}
	raw, err := client.call(http.MethodPost, "dag/precheck", payload)
	if err != nil {
		return err
	}
	var report struct {
		OK           bool     `json:"ok"`
		TrainID      string   `json:"train_id"`
		OrderedIDs   []string `json:"ordered_ids"`
		TailID       string   `json:"tail_id"`
		ErrorCount   int      `json:"error_count"`
		WarningCount int      `json:"warning_count"`
		Findings     []struct {
			Severity string `json:"severity"`
			Code     string `json:"code"`
			ItemID   string `json:"item_id"`
			Message  string `json:"message"`
		} `json:"findings"`
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		return err
	}
	if jsonOutput {
		fmt.Fprintln(out, string(raw))
		if !report.OK {
			return fmt.Errorf("dag precheck failed (%d error(s), %d warning(s))", report.ErrorCount, report.WarningCount)
		}
		return nil
	}
	status := "PASS"
	if !report.OK {
		status = "FAIL"
	}
	fmt.Fprintf(out, "precheck [%s] train=%s order=%v tail=%s errors=%d warnings=%d\n",
		status, report.TrainID, report.OrderedIDs, report.TailID, report.ErrorCount, report.WarningCount)
	for _, f := range report.Findings {
		fmt.Fprintf(out, "  [%s] %s (%s): %s\n", strings.ToUpper(f.Severity), f.Code, f.ItemID, f.Message)
	}
	if !report.OK {
		return fmt.Errorf("dag precheck failed (%d error(s), %d warning(s))", report.ErrorCount, report.WarningCount)
	}
	return nil
}
