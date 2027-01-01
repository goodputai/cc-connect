package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func runCron(args []string) {
	if len(args) == 0 {
		printCronUsage()
		return
	}

	switch canonicalCronSubcommand(args[0]) {
	case "add":
		runCronAdd(args[1:])
	case "list":
		runCronList(args[1:])
	case "edit":
		runCronEdit(args[1:])
	case "info":
		runCronInfo(args[1:])
	case "exec":
		runCronExec(args[1:])
	case "del", "delete", "rm", "remove":
		runCronDel(args[1:])
	case "--help", "-h", "help":
		printCronUsage()
	default:
		fmt.Fprintf(os.Stderr, "Unknown cron subcommand: %s\n", args[0])
		printCronUsage()
		os.Exit(1)
	}
}

func canonicalCronSubcommand(sub string) string {
	switch sub {
	case "run", "trigger":
		return "exec"
	default:
		return sub
	}
}

func closeCronResponseBody(body io.Closer) {
	if err := body.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "Warning: close response body: %v\n", err)
	}
}

func getCronJSON(sockPath, path string, out any) error {
	client := sessionRotationClient(sockPath)
	defer client.CloseIdleConnections()
	resp, err := client.Get("http://unix" + path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("cc-connect is not running (socket not found: %s)", sockPath)
	}
	if err != nil {
		return err
	}
	defer closeCronResponseBody(resp.Body)
	// Older daemons do not expose their policy. Keep the strict defaults.
	if path == "/cron/policy" && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("invalid %s response: %w", path, err)
	}
	return nil
}

func getCronPolicy(sockPath string) (core.CronPolicy, error) {
	snapshot := core.CronPolicySnapshot{CronPolicy: core.DefaultCronPolicy()}
	if err := getCronJSON(sockPath, "/cron/policy", &snapshot); err != nil {
		// Still give actionable validation feedback when the daemon is down.
		return core.DefaultCronPolicy(), err
	}
	if snapshot.TimeZone == "" { // older daemon
		return snapshot.CronPolicy, nil
	}
	var err error
	if snapshot.TimeZone == "Local" {
		// The Unix socket connects to a daemon on this host. Its Local is
		// /etc/localtime, even if this CLI process has a TZ override.
		var data []byte
		data, err = os.ReadFile("/etc/localtime")
		if err == nil {
			snapshot.Location, err = time.LoadLocationFromTZData("Local", data)
		}
	} else {
		snapshot.Location, err = time.LoadLocation(snapshot.TimeZone)
	}
	if err != nil {
		return core.DefaultCronPolicy(), fmt.Errorf("invalid /cron/policy time_zone %q: %w", snapshot.TimeZone, err)
	}
	return snapshot.CronPolicy, nil
}

func validateCronAdd(sockPath string, req core.CronAddRequest) error {
	policy, err := getCronPolicy(sockPath)
	job := &core.CronJob{
		Project: req.Project, CronExpr: req.CronExpr, SessionMode: req.SessionMode,
		Mode: req.Mode, Description: req.Description,
	}
	if validationErr := policy.Validate(job, req.OverridePolicy); validationErr != nil {
		return validationErr
	}
	return err
}

func validateCronEdit(sockPath, id, field string, value any, override bool) error {
	policy := core.DefaultCronPolicy()
	var job *core.CronJob
	if core.CronEditNeedsPolicy(field, value) {
		if err := getCronJSON(sockPath, "/cron/info?id="+url.QueryEscape(id), &job); err != nil {
			return err
		}
		if job == nil || job.ID != id {
			return fmt.Errorf("invalid cron info for job %q", id)
		}
		var err error
		if policy, err = getCronPolicy(sockPath); err != nil {
			return err
		}
	}
	return policy.ValidateEdit(job, field, value, override)
}

func runCronAdd(args []string) {
	var project, sessionKey, cronExpr, prompt, execCmd, desc, dataDir, sessionMode, boardSnapshot, fallbackKey string
	var primaryExecutor *core.CronTarget
	var fallbackExecutors []core.CronTarget
	var timeoutMins *int
	var silent, mute, queueDispatch, overridePolicy bool

	var positional []string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--project", "-p":
			if i+1 < len(args) {
				i++
				project = args[i]
			}
		case "--session-key", "--session", "-s":
			if i+1 < len(args) {
				i++
				sessionKey = args[i]
			}
		case "--cron", "-c":
			if i+1 < len(args) {
				i++
				cronExpr = args[i]
			}
		case "--prompt":
			if i+1 < len(args) {
				i++
				prompt = args[i]
			}
		case "--exec":
			if i+1 < len(args) {
				i++
				execCmd = args[i]
			}
		case "--desc", "--description":
			if i+1 < len(args) {
				i++
				desc = args[i]
			}
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		case "--session-mode":
			if i+1 < len(args) {
				i++
				sessionMode = args[i]
			}
		case "--timeout-mins":
			if i+1 < len(args) {
				i++
				n, err := strconv.Atoi(args[i])
				if err != nil {
					fmt.Fprintf(os.Stderr, "Error: invalid --timeout-mins: %v\n", err)
					os.Exit(1)
				}
				timeoutMins = &n
			}
		case "--silent":
			silent = true
		case "--mute":
			mute = true
		case "--override-policy":
			overridePolicy = true
		case "--queue-dispatch":
			queueDispatch = true
		case "--queue-board-snapshot":
			if i+1 == len(args) || strings.HasPrefix(args[i+1], "--") {
				fmt.Fprintln(os.Stderr, "Error: --queue-board-snapshot requires a board name")
				os.Exit(1)
			}
			i++
			boardSnapshot = args[i]
		case "--primary-executor":
			if i+1 == len(args) || strings.HasPrefix(args[i+1], "--") {
				fmt.Fprintln(os.Stderr, "Error: --primary-executor requires instance/project/session_key")
				os.Exit(1)
			}
			i++
			target, err := core.ParseCronTarget(args[i])
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: invalid --primary-executor: %v\n", err)
				os.Exit(1)
			}
			primaryExecutor = &target
		case "--fallback-executor":
			if i+1 == len(args) || strings.HasPrefix(args[i+1], "--") {
				fmt.Fprintln(os.Stderr, "Error: --fallback-executor requires instance/project/session_key")
				os.Exit(1)
			}
			i++
			target, err := core.ParseCronTarget(args[i])
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: invalid --fallback-executor: %v\n", err)
				os.Exit(1)
			}
			fallbackExecutors = append(fallbackExecutors, target)
		case "--fallback-key":
			if i+1 == len(args) || strings.HasPrefix(args[i+1], "--") {
				fmt.Fprintln(os.Stderr, "Error: --fallback-key requires a key")
				os.Exit(1)
			}
			i++
			fallbackKey = args[i]
		case "--help", "-h":
			printCronAddUsage()
			return
		default:
			positional = append(positional, args[i])
		}
	}

	// Fallback to env vars (set by cc-connect when spawning agent)
	if project == "" {
		project = os.Getenv("CC_PROJECT")
	}
	if sessionKey == "" {
		sessionKey = os.Getenv("CC_SESSION_KEY")
	}

	// If cron expr not provided via --cron, try positional: first 5 fields are cron, rest is prompt/exec
	if cronExpr == "" && len(positional) >= 6 {
		cronExpr = strings.Join(positional[:5], " ")
		if prompt == "" && execCmd == "" {
			prompt = strings.Join(positional[5:], " ")
		}
	} else if prompt == "" && execCmd == "" && len(positional) > 0 {
		prompt = strings.Join(positional, " ")
	}

	if cronExpr == "" || (prompt == "" && execCmd == "") {
		fmt.Fprintln(os.Stderr, "Error: cron expression and either --prompt or --exec are required")
		printCronAddUsage()
		os.Exit(1)
	}
	if prompt != "" && execCmd != "" {
		fmt.Fprintln(os.Stderr, "Error: --prompt and --exec are mutually exclusive")
		os.Exit(1)
	}

	sockPath := resolveSocketPath(dataDir)
	body := core.CronAddRequest{
		Project: project, SessionKey: sessionKey, CronExpr: cronExpr,
		Prompt: prompt, Exec: execCmd, Description: desc, Mute: mute,
		QueueDispatch: queueDispatch, QueueBoardSnapshot: boardSnapshot,
		PrimaryExecutor: primaryExecutor, FallbackExecutors: fallbackExecutors,
		FallbackKey: fallbackKey, SessionMode: sessionMode, TimeoutMins: timeoutMins,
		OverridePolicy: overridePolicy,
	}
	if silent {
		body.Silent = &silent
	}
	if err := validateCronAdd(sockPath, body); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	payload, _ := json.Marshal(body)

	resp, err := apiPost(sockPath, "/cron/add", payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer closeCronResponseBody(resp.Body)

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "Error: %s\n", strings.TrimSpace(string(respBody)))
		os.Exit(1)
	}

	var result map[string]any
	if err := json.Unmarshal(respBody, &result); err != nil {
		fmt.Fprintf(os.Stderr, "Error: invalid response: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Cron job created: %s\n", result["id"])
	fmt.Printf("Schedule: %s\n", result["cron_expr"])
	if execCmd != "" {
		fmt.Printf("Command: %s\n", result["exec"])
	} else {
		fmt.Printf("Prompt: %s\n", result["prompt"])
	}
}

func runCronList(args []string) {
	var project, dataDir string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--project", "-p":
			if i+1 < len(args) {
				i++
				project = args[i]
			}
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		}
	}

	if project == "" {
		project = os.Getenv("CC_PROJECT")
	}

	sockPath := resolveSocketPath(dataDir)
	if _, err := os.Stat(sockPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Error: cc-connect is not running (socket not found: %s)\n", sockPath)
		os.Exit(1)
	}

	path := "/cron/list"
	if project != "" {
		path += "?project=" + url.QueryEscape(project)
	}

	var jobs []map[string]any
	if err := getCronJSON(sockPath, path, &jobs); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	if len(jobs) == 0 {
		fmt.Println("No scheduled tasks.")
		return
	}

	fmt.Printf("Scheduled tasks (%d):\n\n", len(jobs))
	for _, j := range jobs {
		enabled := "✅"
		if e, ok := j["enabled"].(bool); ok && !e {
			enabled = "⏸"
		}
		id, _ := j["id"].(string)
		expr, _ := j["cron_expr"].(string)
		prompt, _ := j["prompt"].(string)
		execCmd, _ := j["exec"].(string)
		desc, _ := j["description"].(string)
		display := desc
		if display == "" {
			if execCmd != "" {
				display = "🖥 " + execCmd
			} else {
				display = prompt
			}
			if len(display) > 60 {
				display = display[:60] + "..."
			}
		}
		if queueDispatch, _ := j["queue_dispatch"].(bool); queueDispatch {
			display += " [queue]"
			if board, _ := j["queue_board_snapshot"].(string); board != "" {
				display += " [snapshot " + board + "]"
			}
			if fallbacks, ok := j["fallback_executors"].([]any); ok && len(fallbacks) > 0 {
				display += fmt.Sprintf(" [fallback:%d]", len(fallbacks))
			}
		}
		started := cronDisplayTime(j["last_started_at"])
		if started == "" {
			started = "-"
		}
		fmt.Printf("  %s %s  %s  %s  last_started_at=%s\n", enabled, id, expr, display, started)
	}
}

// A missing field from older daemons and a zero time both mean no recorded run.
func cronDisplayTime(value any) string {
	s, _ := value.(string)
	if t, err := time.Parse(time.RFC3339Nano, s); err != nil || t.IsZero() {
		return ""
	}
	return s
}

func runCronExec(args []string) {
	var id, dataDir string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		case "--help", "-h":
			printCronExecUsage()
			return
		default:
			if id == "" {
				id = args[i]
			}
		}
	}

	if id == "" {
		fmt.Fprintln(os.Stderr, "Error: job ID is required")
		printCronExecUsage()
		os.Exit(1)
	}

	sockPath := resolveSocketPath(dataDir)
	if _, err := os.Stat(sockPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Error: cc-connect is not running (socket not found: %s)\n", sockPath)
		os.Exit(1)
	}

	payload, _ := json.Marshal(map[string]any{"id": id})
	resp, err := apiPost(sockPath, "/cron/exec", payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer closeCronResponseBody(resp.Body)

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		fmt.Fprintf(os.Stderr, "Error: %s\n", strings.TrimSpace(string(body)))
		os.Exit(1)
	}

	fmt.Printf("Triggered cron job: %s\n", id)
}

func runCronDel(args []string) {
	var dataDir string
	var id string

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		default:
			id = args[i]
		}
	}

	if id == "" {
		fmt.Fprintln(os.Stderr, "Error: job ID is required")
		os.Exit(1)
	}

	sockPath := resolveSocketPath(dataDir)
	if _, err := os.Stat(sockPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Error: cc-connect is not running (socket not found: %s)\n", sockPath)
		os.Exit(1)
	}

	payload, _ := json.Marshal(map[string]string{"id": id})
	resp, err := apiPost(sockPath, "/cron/del", payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer closeCronResponseBody(resp.Body)

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "Error: %s\n", strings.TrimSpace(string(body)))
		os.Exit(1)
	}

	fmt.Printf("Cron job %s deleted.\n", id)
}

func runCronInfo(args []string) {
	var dataDir, id, field string

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		default:
			if id == "" {
				id = args[i]
			} else if field == "" {
				field = args[i]
			}
		}
	}

	if id == "" {
		fmt.Fprintln(os.Stderr, "Error: job ID is required")
		fmt.Fprintln(os.Stderr, "Usage: cc-connect cron info <id> [field]")
		fmt.Fprintln(os.Stderr, "Use 'cc-connect cron list' to see all task IDs.")
		os.Exit(1)
	}

	sockPath := resolveSocketPath(dataDir)
	if _, err := os.Stat(sockPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Error: cc-connect is not running (socket not found: %s)\n", sockPath)
		os.Exit(1)
	}

	var result map[string]any
	if err := getCronJSON(sockPath, "/cron/info?id="+url.QueryEscape(id), &result); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	if result == nil {
		fmt.Fprintln(os.Stderr, "Error: invalid cron info response")
		os.Exit(1)
	}
	for _, key := range []string{"last_started_at", "last_run"} {
		if cronDisplayTime(result[key]) == "" {
			result[key] = nil
		}
	}

	// If field specified, extract and print only that field
	if field != "" {
		val, ok := result[field]
		if !ok {
			switch field {
			case "queue_dispatch":
				val, ok = false, true
			case "queue_board_snapshot", "fallback_key":
				val, ok = "", true
			case "primary_executor":
				val, ok = nil, true
			case "fallback_executors":
				val, ok = []any{}, true
			}
		}
		if !ok {
			fmt.Fprintf(os.Stderr, "Error: field '%s' not found\n", field)
			fmt.Fprintln(os.Stderr, "Available fields:")
			for k := range result {
				fmt.Fprintf(os.Stderr, "  - %s\n", k)
			}
			os.Exit(1)
		}
		// Output field value (string directly, otherwise JSON formatted)
		if s, ok := val.(string); ok {
			fmt.Println(s)
		} else {
			data, _ := json.MarshalIndent(val, "", "  ")
			fmt.Println(string(data))
		}
		return
	}

	// Pretty-print full JSON
	prettyJSON, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: invalid JSON response: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(prettyJSON))
}

func cronEditAllowsEmpty(field string) bool {
	switch field {
	case "queue_board_snapshot", "primary_executor", "fallback_executors", "fallback_key":
		return true
	default:
		return false
	}
}

func runCronEdit(args []string) {
	var dataDir string
	var id, field string
	var valueStr string
	var hasValue, overridePolicy bool

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--data-dir":
			if i+1 < len(args) {
				i++
				dataDir = args[i]
			}
		case "--help", "-h":
			printCronEditUsage()
			return
		case "--override-policy":
			overridePolicy = true
		default:
			if id == "" {
				id = args[i]
			} else if field == "" {
				field = args[i]
			} else if !hasValue {
				valueStr, hasValue = args[i], true
			}
		}
	}

	if id == "" {
		fmt.Fprintln(os.Stderr, "Error: job ID is required")
		fmt.Fprintln(os.Stderr, "Run 'cc-connect cron edit --help' for usage.")
		os.Exit(1)
	}
	if field == "" {
		fmt.Fprintln(os.Stderr, "Error: field name is required")
		fmt.Fprintln(os.Stderr, "Run 'cc-connect cron edit --help' for usage.")
		os.Exit(1)
	}
	if !hasValue || (valueStr == "" && !cronEditAllowsEmpty(field)) {
		fmt.Fprintln(os.Stderr, "Error: value is required")
		fmt.Fprintln(os.Stderr, "Run 'cc-connect cron edit --help' for usage.")
		os.Exit(1)
	}

	value, err := parseCronEditValue(field, valueStr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error: "+err.Error())
		os.Exit(1)
	}

	sockPath := resolveSocketPath(dataDir)
	if err := validateCronEdit(sockPath, id, field, value, overridePolicy); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	if _, err := os.Stat(sockPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Error: cc-connect is not running (socket not found: %s)\n", sockPath)
		os.Exit(1)
	}

	payload, _ := json.Marshal(map[string]any{"id": id, "field": field, "value": value, "override_policy": overridePolicy})
	resp, err := apiPost(sockPath, "/cron/edit", payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer closeCronResponseBody(resp.Body)

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "Error: %s\n", strings.TrimSpace(string(body)))
		os.Exit(1)
	}

	// Pretty-print updated job
	var prettyJSON bytes.Buffer
	if err := json.Indent(&prettyJSON, body, "", "  "); err != nil {
		fmt.Fprintf(os.Stderr, "Error: invalid JSON response: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Updated job %s:\n%s\n", id, prettyJSON.String())
}

// parseCronEditValue converts the user-supplied <value> argument into the
// concrete Go type the cron-edit handler expects on the wire. Bool and
// integer fields must arrive as JSON booleans and numbers.
//
// `silent` was previously missing from the bool case here even though it's
// documented as a bool in printCronEditUsage, so `cc-connect cron edit <id>
// silent true` failed with "unknown or invalid field: silent" — see the
// regression test in cron_edit_test.go.
func parseCronEditValue(field, valueStr string) (any, error) {
	switch field {
	case "enabled", "mute", "silent", "queue_dispatch":
		v, err := strconv.ParseBool(valueStr)
		if err != nil {
			return nil, fmt.Errorf("%s must be true or false", field)
		}
		return v, nil
	case "timeout_mins":
		v, err := strconv.Atoi(valueStr)
		if err != nil {
			return nil, fmt.Errorf("timeout_mins must be an integer")
		}
		return v, nil
	default:
		// String fields: project, session_key, cron_expr, prompt, exec,
		// work_dir, description, session_mode, mode
		return valueStr, nil
	}
}

func apiPost(sockPath, path string, payload []byte) (*http.Response, error) {
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
				return net.Dial("unix", sockPath)
			},
		},
	}
	return client.Post("http://unix"+path, "application/json", bytes.NewReader(payload))
}

func printCronUsage() {
	fmt.Println(`Usage: cc-connect cron <command> [options]

Commands:
  add       Create a new scheduled task
  list      List tasks and last_started_at (- when no start was recorded)
  exec <id> Trigger a scheduled task immediately
  edit      Edit a scheduled task field
  info <id> [field]  Show detailed info of a scheduled task
                     (e.g. last_started_at for start or last_run for completion)
  del <id>  Delete a scheduled task

Run 'cc-connect cron <command> --help' for details.`)
}

func printCronAddUsage() {
	fmt.Println(`Usage: cc-connect cron add [options] [<min> <hour> <day> <month> <weekday> <prompt>]

Create a new scheduled task (agent prompt or shell command).

Options:
  -p, --project <name>       Target project (auto-detected from CC_PROJECT env)
  -s, --session-key <key>    Target session (CC_SESSION_KEY or the project's only registered session)
  -c, --cron <expr>          Cron expression, e.g. "0 6 * * *"
      --prompt <text>        Task prompt (runs through agent)
      --exec <command>       Shell command (runs directly, mutually exclusive with --prompt)
      --desc <text>          Short description
      --session-mode <mode>  new_per_run (or new-per-run, required by default) or reuse
      --override-policy      Request an audited policy exception for this write only
      --timeout-mins <n>     Max minutes to wait per run (0 = no limit; default 30 if omitted)
      --silent               Suppress cron start notification
      --mute                 Suppress all chat messages
      --queue-dispatch       Enqueue the prompt in the center queue
      --queue-board-snapshot <A|B|DH>  Include the board when dispatch starts
      --primary-executor <instance/project/session_key>  Override primary executor target
      --fallback-executor <instance/project/session_key> Ordered fallback executor (repeatable)
      --fallback-key <key>   Shared idempotency key for mirror cron jobs across hosts
      --data-dir <path>      Data directory (default: ~/.cc-connect)
  -h, --help                 Show this help

Examples:
  cc-connect cron add --cron "0 6 * * *" --prompt "Collect GitHub trending data" --desc "Daily Trending" --session-mode new_per_run
  cc-connect cron add --cron "TZ=UTC 0 */2 * * *" --exec "df -h" --desc "Disk usage check" --session-mode new_per_run
  cc-connect cron add --cron "0 9 * * *" --prompt "Daily standup reminder" --silent --session-mode new_per_run
  cc-connect cron add --session-mode new_per_run 0 6 '*' '*' '*' Collect GitHub trending data and send me a summary`)
}

func printCronExecUsage() {
	fmt.Println(`Usage: cc-connect cron exec <id> [options]

Trigger an existing scheduled task immediately.

Options:
      --data-dir <path>      Data directory (default: ~/.cc-connect)
  -h, --help                 Show this help

Example:
  cc-connect cron exec abc123
  cc-connect cron run abc123`)
}

func printCronEditUsage() {
	fmt.Println(`Usage: cc-connect cron edit <id> <field> <value> [options]

Edit a specific field of an existing scheduled task.

Editable Fields (string):
  project       Target project name
  session_key   Target session key
  cron_expr     Cron expression, e.g. "0 6 * * *"
  prompt        Task prompt (runs through agent)
  exec          Shell command (runs directly)
  work_dir      Working directory for exec
  description   Short description
  session_mode  reuse or new_per_run
  queue_board_snapshot  A, B, DH, or an empty string to clear
  primary_executor      instance/project/session_key (or empty string to clear)
  fallback_executors    comma-separated instance/project/session_key or JSON array (empty to clear)
  fallback_key          shared idempotency key for mirror cron jobs (empty to clear)

Editable Fields (bool: true/false):
  enabled       Enable or disable the task
  mute          Suppress all messages
  silent        Suppress start notification
  queue_dispatch      Enqueue prompt jobs in the center queue (true/false)

Editable Fields (int: number):
  timeout_mins  Max minutes per run (0 = no limit)

Read-only Fields (cannot be edited):
  id, created_at, last_started_at, last_run, last_error

Options:
      --override-policy  Request an audited policy exception for this write only
      --data-dir <path>  Data directory (default: ~/.cc-connect)
  -h, --help             Show this help

Examples:
  cc-connect cron edit abc123 session_mode new_per_run
  cc-connect cron edit abc123 cron_expr "0 9 * * *"
  cc-connect cron edit abc123 enabled false
  cc-connect cron edit abc123 description "Daily standup reminder"
  cc-connect cron edit abc123 timeout_mins 60
  cc-connect cron edit abc123 mute true`)
}
