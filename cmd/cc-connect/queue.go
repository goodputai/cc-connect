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
	Executor                                                  *struct{} `json:"executor"`
	LastError                                                 string    `json:"last_error"`
	ResolvedBy                                                string    `json:"resolved_by"`
	Stalled                                                   bool      `json:"stalled"`
}

func (it queueCommandItem) displayStatus() string {
	if it.Stalled {
		return it.State + "/疑似卡死"
	}
	return core.QueueDisplayStatus(it.State, it.Executor != nil, it.LastError, it.Result, it.ResolvedBy)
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
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &queueCommandClient{client, strings.TrimSuffix(addr.String(), "/")}, nil
}

func (c *queueCommandClient) call(method, path string, payload any) (json.RawMessage, error) {
	var data []byte
	var err error
	if payload != nil {
		if data, err = json.Marshal(payload); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequest(method, c.origin+"/v1/queue/"+path, bytes.NewReader(data))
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

func queueCommand(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(out, "Usage: cc-connect queue add|move|due|list|bottleneck [flags]")
		fmt.Fprintln(out, "       cc-connect queue cancel <q_ID> --reason <reason> [--center URL] [--board BOARD]")
		return nil
	}
	cmd := args[0]
	f := flag.NewFlagSet("cc-connect queue "+cmd, flag.ContinueOnError)
	board := f.String("board", "", "board name (A, B or DH)")
	center := f.String("center", os.Getenv("CCQ_CENTER"), "queue center HTTP(S) origin")
	var id, title, line, owner, by, due, source, waiting, priority, follows, state, evidence, reason, idem string
	var instance, project, session, prompt string
	var open, overdue, jsonOutput bool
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
		f.StringVar(&waiting, "waiting", "", "dependency IDs, comma-separated")
	case "move":
		f.StringVar(&id, "id", "", "item ID")
		f.StringVar(&state, "to", "", "new state (待办, 进行中, 完成 or 取消)")
		f.StringVar(&evidence, "evidence", "", "completion evidence or cancellation reason")
		f.StringVar(&waiting, "waiting", "", "dependency IDs, comma-separated")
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
			f.BoolVar(&open, "open", false, "show open items")
			f.BoolVar(&overdue, "overdue", false, "show overdue open items")
		} else {
			f.IntVar(&limit, "limit", 10, "maximum number of bottlenecks")
		}
	default:
		return fmt.Errorf("unknown queue command %q", cmd)
	}
	if cmd == "add" || cmd == "move" {
		f.StringVar(&instance, "instance", "", "executor instance")
		f.StringVar(&project, "project", "", "executor project")
		f.StringVar(&session, "session", "", "executor session key")
		f.StringVar(&prompt, "prompt", "", "instructions to send to the executor")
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
	if *board == "" && cmd != "bottleneck" && cmd != "cancel" {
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
			if state == "" {
				return errors.New("--to is required")
			}
			body["state"] = state
			if evidence != "" {
				body["evidence"] = []string{evidence}
			}
			f.Visit(func(v *flag.Flag) {
				if v.Name == "waiting" {
					body["waits_on"] = queueCommandWaits(waiting)
				}
			})
			if executor != nil {
				body["executor"] = executor
			}
			if prompt != "" {
				body["prompt"] = prompt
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
			fmt.Fprintf(out, "%s %s -> %s\n", id, prior.State, state)
		} else {
			fmt.Fprintf(out, "%s 截止 %s -> %s（%s）\n", id, prior.Due, due, reason)
		}
		return nil
	}
	q := url.Values{"board": {*board}, "line": {line}, "state": {state}}
	if cmd == "list" {
		q.Set("open", strconv.FormatBool(open))
		q.Set("overdue", strconv.FormatBool(overdue))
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
	q.Set("limit", "1000")
	var all []row
	for {
		raw, err := client.call(http.MethodGet, "items?"+q.Encode(), nil)
		if err != nil {
			return err
		}
		var records []json.RawMessage
		if err := json.Unmarshal(raw, &records); err != nil {
			return err
		}
		for _, record := range records {
			var item queueCommandItem
			if err := json.Unmarshal(record, &item); err != nil {
				return err
			}
			due, _ := core.ParseQueueDue(item.Due)
			all = append(all, row{item, record, due})
		}
		if len(records) < 1000 {
			break
		}
		q.Set("after", strconv.FormatInt(all[len(all)-1].item.Seq, 10))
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
