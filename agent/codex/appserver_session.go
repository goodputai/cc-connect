package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type rpcResponseEnvelope struct {
	failure   error // local transport rejection, never decoded from the wire
	completed bool
	accepted  bool            // matched a started notification before the RPC response
	canceled  bool            // explicit cancellation won this ID, not a later Close
	ID        any             `json:"id"`
	Result    json.RawMessage `json:"result"`
	Error     *rpcError       `json:"error"`
}

type rpcNotificationEnvelope struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type initResponse struct {
	ProtocolVersion string `json:"protocolVersion"`
}

type threadStartResponse struct {
	Cwd             string  `json:"cwd"`
	Model           string  `json:"model"`
	ReasoningEffort *string `json:"reasoningEffort"`
	Thread          struct {
		ID string `json:"id"`
	} `json:"thread"`
}

type threadResumeResponse struct {
	Cwd             string  `json:"cwd"`
	Model           string  `json:"model"`
	ReasoningEffort *string `json:"reasoningEffort"`
	Thread          struct {
		ID string `json:"id"`
	} `json:"thread"`
}

type turnStartResponse struct {
	Turn struct {
		ID string `json:"id"`
	} `json:"turn"`
}

type turnNotification struct {
	ThreadID string `json:"threadId"`
	Turn     struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	} `json:"turn"`
}

type itemNotification struct {
	ThreadID string         `json:"threadId"`
	TurnID   string         `json:"turnId"`
	Item     map[string]any `json:"item"`
}

// threadGoal mirrors the fields of codex's ThreadGoal that we surface.
type threadGoal struct {
	ThreadID   string `json:"threadId"`
	Objective  string `json:"objective"`
	Status     string `json:"status"`
	TokensUsed int64  `json:"tokensUsed"`
}

type threadGoalSetResponse struct {
	Goal threadGoal `json:"goal"`
}

type threadGoalGetResponse struct {
	Goal *threadGoal `json:"goal"`
}

type threadGoalClearResponse struct {
	Cleared bool `json:"cleared"`
}

type threadGoalNotification struct {
	TurnID   string     `json:"turnId"`
	ThreadID string     `json:"threadId"`
	Goal     threadGoal `json:"goal"`
}

type pendingRPC struct {
	ticket    *nativeStart
	method    string
	resumeID  string
	ch        chan rpcResponseEnvelope
	start     bool
	native    bool // only one unresolved start may claim a turn
	goal      bool
	turnID    string
	completed bool
	deadline  time.Time
}

var errTurnBusy = errors.New("codex app-server: another turn is active")

type appServerRateLimitsResponse struct {
	RateLimits          appServerRateLimitSnapshot            `json:"rateLimits"`
	RateLimitsByLimitID map[string]appServerRateLimitSnapshot `json:"rateLimitsByLimitId"`
}

type appServerRateLimitSnapshot struct {
	LimitID   string                    `json:"limitId"`
	LimitName string                    `json:"limitName"`
	PlanType  string                    `json:"planType"`
	Primary   *appServerRateLimitWindow `json:"primary"`
	Secondary *appServerRateLimitWindow `json:"secondary"`
	Credits   *appServerCreditsSnapshot `json:"credits"`
}

type appServerRateLimitWindow struct {
	UsedPercent        int   `json:"usedPercent"`
	WindowDurationMins int   `json:"windowDurationMins"`
	ResetsAt           int64 `json:"resetsAt"`
}

type appServerCreditsSnapshot struct {
	Balance    *string `json:"balance"`
	HasCredits bool    `json:"hasCredits"`
	Unlimited  bool    `json:"unlimited"`
}

type appServerRequestUserInputParams struct {
	ThreadID  string                              `json:"threadId"`
	TurnID    string                              `json:"turnId"`
	ItemID    string                              `json:"itemId"`
	Questions []appServerRequestUserInputQuestion `json:"questions"`
}

type appServerRequestUserInputQuestion struct {
	ID       string                            `json:"id"`
	Header   string                            `json:"header"`
	Question string                            `json:"question"`
	IsOther  bool                              `json:"isOther"`
	IsSecret bool                              `json:"isSecret"`
	Options  []appServerRequestUserInputOption `json:"options"`
}

type appServerRequestUserInputOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

type appServerRequestUserInputResponse struct {
	Answers map[string]appServerRequestUserInputAnswer `json:"answers"`
}

type appServerRequestUserInputAnswer struct {
	Answers []string `json:"answers"`
}

type appServerSession struct {
	url            string
	workDir        string
	model          string
	effort         string
	mode           string
	baseURL        string
	modelProvider  string
	extraEnv       []string
	codexHome      string
	promptPreamble string

	events chan core.Event

	ctx    context.Context
	cancel context.CancelFunc

	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdout  *os.File // owned by the reader, not cmd.Wait
	exitErr error    // procMu
	procMu  sync.Mutex
	writeMu sync.Mutex

	nextID atomic.Int64

	pendingMu      sync.Mutex
	ticket         *nativeStart // pendingMu
	acknowledged   uint64
	resumed        bool
	early          []rpcNotificationEnvelope
	earlyBytes     int
	paused         bool                 // eventMu
	quarantined    bool                 // eventMu: never publish ambiguous native frames
	batchTarget    *core.DeferredTarget // eventMu
	pending        map[int64]pendingRPC
	transportEnded bool  // pendingMu
	sealed         bool  // pendingMu, admission closed before rotation or protocol failure
	transportErr   error // queueMu, nil on explicit shutdown
	eventMu        sync.Mutex
	overflow       []core.Event
	deliveryStop   chan struct{}
	deliveryDone   chan struct{}
	deliveryClosed bool
	deliverySealed bool

	approvalsMu      sync.Mutex
	pendingApprovals map[string]*approval

	threadID atomic.Value
	alive    atomic.Bool

	closeOnce sync.Once
	wg        sync.WaitGroup

	workStateMu       sync.RWMutex
	workStateCallback func()

	queueDeliveryMu               sync.Mutex // serializes queue RPCs with clear/close
	queueMu                       sync.Mutex
	closing                       bool // guarded by queueMu; distinct from unexpected transport failure
	messageQueue                  []*deferredMessage
	queueWake                     chan struct{}
	queueEpoch                    uint64
	queueInFlight                 int
	queueAttempts, queueMisses    int
	queueWatchdog                 *time.Timer // guarded by queueMu
	queueWatchdogTriggers         int
	turnSequence, turnCompletions uint64 // guarded by stateMu
	turnUnsteerable               bool
	lastTurnCompletedAt           time.Time // guarded by stateMu

	stateMu                sync.Mutex
	pendingMsgs            []string
	currentTurn            string
	finishedTurns          map[string]struct{} // only IDs of completed turns on this session's own thread
	lastNativeTurnActivity time.Time           // guarded by stateMu; also refreshed by a new goal
	preambleSent           bool

	goalClearPending  int
	goalClearInFlight bool
	goalClearEarly    bool
	goalSetAfterClear bool
	goalMu            sync.Mutex // mirrors thread/goal/* for /goal status and message gating
	goalObjective     string
	goalStatus        string
	goalTokensUsed    int64
	resumeGoal        string
	goalNotice        string // notice held until the current turn's result is out

	runtimeMu sync.RWMutex
	usage     *core.UsageReport
	context   *core.ContextUsage
}

const (
	appServerRequestTimeout      = 120 * time.Second
	appServerUsageRefreshTimeout = 1500 * time.Millisecond
)

func newAppServerSession(ctx context.Context, url, workDir, model, effort, mode, resumeID, baseURL, modelProvider string, extraEnv []string, codexHome string, systemPrompt string, appendPrompt string) (*appServerSession, error) {
	sessionCtx, cancel := context.WithCancel(ctx)
	s := &appServerSession{
		url:              url,
		workDir:          workDir,
		model:            model,
		effort:           effort,
		mode:             mode,
		baseURL:          baseURL,
		modelProvider:    modelProvider,
		extraEnv:         append([]string(nil), extraEnv...),
		codexHome:        strings.TrimSpace(codexHome),
		promptPreamble:   buildCodexPromptPreamble(systemPrompt, appendPrompt),
		events:           make(chan core.Event, 128),
		ctx:              sessionCtx,
		cancel:           cancel,
		pending:          make(map[int64]pendingRPC),
		pendingApprovals: make(map[string]*approval),
		preambleSent:     resumeID != "" && resumeID != core.ContinueSession,
	}
	s.alive.Store(true)

	if err := s.connect(); err != nil {
		cancel()
		return nil, err
	}

	if err := s.initialize(); err != nil {
		_ = s.Close()
		return nil, err
	}

	if err := s.ensureThread(resumeID); err != nil {
		_ = s.Close()
		return nil, err
	}
	if err := s.refreshUsage(context.Background()); err != nil {
		slog.Debug("codex app-server: initial rate limit fetch failed", "error", err)
	}

	return s, nil
}

func (s *appServerSession) connect() error {
	args := []string{"app-server"}
	if strings.TrimSpace(s.url) != "" {
		args = append(args, "--listen", strings.TrimSpace(s.url))
	}
	if model := strings.TrimSpace(s.model); model != "" {
		args = append(args, "-c", fmt.Sprintf("model=%q", model))
	}
	if effort := strings.TrimSpace(s.effort); effort != "" {
		args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", effort))
	}
	if provider := strings.TrimSpace(s.modelProvider); provider != "" {
		args = append(args, "-c", fmt.Sprintf("model_provider=%q", provider))
	}
	if baseURL := strings.TrimSpace(s.baseURL); baseURL != "" {
		args = append(args, "-c", fmt.Sprintf("openai_base_url=%q", baseURL))
	}
	cmd := exec.CommandContext(s.ctx, "codex", args...)
	cmd.Dir = s.workDir
	env := append([]string(nil), s.extraEnv...)
	if s.codexHome != "" {
		env = append(env, "CODEX_HOME="+s.codexHome)
	}
	if len(env) > 0 {
		cmd.Env = core.MergeEnv(os.Environ(), env)
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("codex app-server stdin pipe: %w", err)
	}
	// cmd.Wait closes StdoutPipe even if the last completed frame is still
	// buffered. Keep our own reader until EOF, including on non-zero exit.
	stdout, writer, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return fmt.Errorf("codex app-server stdout pipe: %w", err)
	}
	defer writer.Close()
	cmd.Stdout = writer
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return fmt.Errorf("codex app-server stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		return fmt.Errorf("codex app-server start: %w", err)
	}

	s.cmd, s.stdin, s.stdout = cmd, stdin, stdout
	context.AfterFunc(s.ctx, func() { s.stopTransport(context.Canceled) })

	slog.Info("codex app-server session started", "transport", "stdio", "pid", cmd.Process.Pid, "work_dir", s.workDir)

	s.wg.Add(3)
	go s.readLoop(stdout)
	go s.stderrLoop(stderr)
	go s.waitLoop()
	return nil
}

func (s *appServerSession) initialize() error {
	params := map[string]any{
		"clientInfo": map[string]any{
			"name":    "cc-connect-codex-agent",
			"title":   "CC Connect Codex Agent",
			"version": "0.1.0",
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
			"optOutNotificationMethods": []string{
				"command/exec/outputDelta",
				"item/agentMessage/delta",
				"item/plan/delta",
				"item/fileChange/outputDelta",
				"item/reasoning/summaryTextDelta",
				"item/reasoning/textDelta",
			},
		},
	}

	var resp initResponse
	if err := s.request("initialize", params, &resp); err != nil {
		return fmt.Errorf("codex app-server initialize: %w", err)
	}
	if err := s.notify("initialized", nil); err != nil {
		return fmt.Errorf("codex app-server initialized notify: %w", err)
	}
	return nil
}

func (s *appServerSession) ensureThread(resumeID string) error {
	if resumeID != "" && resumeID != core.ContinueSession {
		params := s.threadRequestParams()
		params["threadId"] = resumeID
		params["persistExtendedHistory"] = true

		var resp threadResumeResponse
		if err := s.request("thread/resume", params, &resp); err != nil {
			return err
		}
		if resp.Thread.ID == "" {
			return fmt.Errorf("codex app-server resume returned empty thread id")
		}
		s.applyThreadRuntimeState(resp.Cwd, resp.Model, resp.ReasoningEffort)
		s.threadID.Store(resp.Thread.ID)
		slog.Info("codex app-server thread resumed", "thread_id", resp.Thread.ID)
		if err := s.syncGoalAfterResume(); err != nil {
			if core.IsGoalQuery(s.ctx) {
				return err
			}
			slog.Warn("codex app-server goal sync after resume failed", "error", err)
		}
		return nil
	}

	var resp threadStartResponse
	if err := s.request("thread/start", s.threadRequestParams(), &resp); err != nil {
		return err
	}
	if resp.Thread.ID == "" {
		return fmt.Errorf("codex app-server start returned empty thread id")
	}
	s.applyThreadRuntimeState(resp.Cwd, resp.Model, resp.ReasoningEffort)
	s.threadID.Store(resp.Thread.ID)
	slog.Info("codex app-server thread started", "thread_id", resp.Thread.ID)
	return nil
}

func (s *appServerSession) threadRequestParams() map[string]any {
	params := map[string]any{
		"experimentalRawEvents":  false,
		"persistExtendedHistory": false,
	}
	if model := s.GetModel(); model != "" {
		params["model"] = model
	}
	if approval, sandbox := appServerModeSettings(s.mode); approval != "" {
		params["approvalPolicy"] = approval
		if sandbox != "" {
			params["sandbox"] = sandbox
		}
	}
	return params
}

func appServerModeSettings(mode string) (approval string, sandbox string) {
	switch normalizeMode(mode) {
	case "auto-edit", "full-auto":
		return "never", "workspace-write"
	case "yolo":
		return "never", "danger-full-access"
	default:
		return "on-request", "read-only"
	}
}

func (s *appServerSession) applyThreadRuntimeState(workDir, model string, effort *string) {
	s.runtimeMu.Lock()
	defer s.runtimeMu.Unlock()
	if dir := strings.TrimSpace(workDir); dir != "" {
		s.workDir = dir
	}
	if m := strings.TrimSpace(model); m != "" {
		s.model = m
	}
	s.effort = normalizeRuntimeReasoningEffort(stringValue(effort))
}

func (s *appServerSession) refreshUsage(ctx context.Context) error {
	timeout := appServerUsageRefreshTimeout
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			if until := time.Until(deadline); until > 0 && until < timeout {
				timeout = until
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if timeout <= 0 {
		return context.DeadlineExceeded
	}

	var resp appServerRateLimitsResponse
	if err := s.requestWithTimeout("account/rateLimits/read", map[string]any{}, &resp, timeout); err != nil {
		return err
	}
	s.storeUsage(mapAppServerRateLimits(resp))
	return nil
}

func (s *appServerSession) cachedUsage() *core.UsageReport {
	s.runtimeMu.RLock()
	defer s.runtimeMu.RUnlock()
	return cloneUsageReport(s.usage)
}

func (s *appServerSession) cachedContextUsage() *core.ContextUsage {
	s.runtimeMu.RLock()
	defer s.runtimeMu.RUnlock()
	return cloneContextUsage(s.context)
}

func (s *appServerSession) storeUsage(report *core.UsageReport) {
	s.runtimeMu.Lock()
	defer s.runtimeMu.Unlock()
	s.usage = cloneUsageReport(report)
}

func (s *appServerSession) storeContextUsage(usage *core.ContextUsage) {
	s.runtimeMu.Lock()
	defer s.runtimeMu.Unlock()
	s.context = cloneContextUsage(usage)
}

func (s *appServerSession) Send(prompt string, messageID string, images []core.ImageAttachment, files []core.FileAttachment) error {
	err := s.send(prompt, messageID, images, files)
	if err == nil {
		s.notifyWorkStateChanged()
	}
	return err
}

// send is also used by the deferred worker while it owns queueDeliveryMu. Its
// caller publishes the state change only after releasing that lock.
func (s *appServerSession) send(prompt string, messageID string, images []core.ImageAttachment, files []core.FileAttachment) error {
	return s.sendInput(prompt, messageID, images, files, nil)
}
func (s *appServerSession) sendInput(prompt string, messageID string, images []core.ImageAttachment, files []core.FileAttachment, t *nativeStart) error {
	if !s.alive.Load() {
		return fmt.Errorf("session is closed")
	}
	// The engine drains stale events before Send, so a notice queued at resume
	// time is released here instead of being drained away.
	s.flushGoalNotice(true)

	if len(files) > 0 {
		filePaths := core.SaveFilesToDisk(s.workDir, messageID, files)
		prompt = core.AppendFileRefs(prompt, filePaths)
	}

	prompt, imagePaths, err := s.stageImages(prompt, images)
	if err != nil {
		return err
	}

	s.stateMu.Lock()
	if !s.preambleSent {
		prompt = prependCodexPromptPreamble(prompt, s.promptPreamble)
		s.preambleSent = true
	}
	s.stateMu.Unlock()

	threadID := s.CurrentSessionID()
	if threadID == "" {
		return fmt.Errorf("codex app-server thread id is empty")
	}

	input := make([]map[string]any, 0, 1+len(imagePaths))
	input = append(input, map[string]any{
		"type":          "text",
		"text":          prompt,
		"text_elements": []any{},
	})
	for _, path := range imagePaths {
		input = append(input, map[string]any{
			"type": "localImage",
			"path": path,
		})
	}

	params := map[string]any{
		"threadId": threadID,
		"input":    input,
	}
	if model := s.GetModel(); model != "" {
		params["model"] = model
	}
	if effort := s.GetReasoningEffort(); effort != "" {
		params["effort"] = effort
	}
	if approval, _ := appServerModeSettings(s.mode); approval != "" {
		params["approvalPolicy"] = approval
	}

	// The reader binds the response in wire order. Writing currentTurn here
	// could erase output or resurrect a turn that finished before Send woke.
	if err := s.requestInput("turn/start", params, nil, appServerRequestTimeout, t); err != nil {
		return fmt.Errorf("codex app-server turn/start: %w", err)
	}
	return nil
}

// SendMidTurn appends text to the active turn without starting a new turn or
// mutating its goal. expectedTurnId makes a concurrent turn transition fail
// explicitly rather than delivering the message to an unintended turn.
func (s *appServerSession) SendMidTurn(prompt, messageID string, images []core.ImageAttachment, files []core.FileAttachment) error {
	if !s.alive.Load() {
		return fmt.Errorf("codex app-server: session is closed")
	}
	if len(images) > 0 || len(files) > 0 {
		return fmt.Errorf("codex app-server turn/steer: attachments require a separate turn")
	}
	threadID := s.CurrentSessionID()
	if threadID == "" {
		return fmt.Errorf("codex app-server turn/steer: thread id is empty")
	}
	s.pendingMu.Lock()
	s.stateMu.Lock()
	turnID := s.currentTurn
	if t := s.ticket; t != nil && (!t.settled || t.err != nil || t.turn != turnID) {
		turnID = ""
	}
	s.stateMu.Unlock()
	s.pendingMu.Unlock()
	if turnID == "" {
		return fmt.Errorf("codex app-server turn/steer: no active turn to steer")
	}
	// Do not hold stateMu over RPC: the notification reader must be able to
	// advance currentTurn while the response is in flight. Review/compact
	// turns and stale ids are rejected by app-server and surfaced unchanged.
	params := map[string]any{
		"threadId":       threadID,
		"expectedTurnId": turnID,
		"input":          []map[string]any{{"type": "text", "text": prompt, "text_elements": []any{}}},
	}
	if err := s.request("turn/steer", params, nil); err != nil {
		return fmt.Errorf("codex app-server turn/steer: %w", err)
	}
	return nil
}

var _ core.MidTurnMessageSender = (*appServerSession)(nil)

func (s *appServerSession) stageImages(prompt string, images []core.ImageAttachment) (string, []string, error) {
	if len(images) == 0 {
		return prompt, nil, nil
	}

	imgDir := filepath.Join(s.workDir, ".cc-connect", "images")
	if err := os.MkdirAll(imgDir, 0o755); err != nil {
		return "", nil, fmt.Errorf("codex app-server: create image dir: %w", err)
	}

	imagePaths := make([]string, 0, len(images))
	for i, img := range images {
		ext := codexImageExt(img.MimeType)
		fname := fmt.Sprintf("img_%d_%d%s", time.Now().UnixMilli(), i, ext)
		fpath := filepath.Join(imgDir, fname)
		if err := os.WriteFile(fpath, img.Data, 0o644); err != nil {
			return "", nil, fmt.Errorf("codex app-server: save image: %w", err)
		}
		imagePaths = append(imagePaths, fpath)
	}

	if strings.TrimSpace(prompt) == "" {
		prompt = "Please analyze the attached image(s)."
	}

	return prompt, imagePaths, nil
}

func (s *appServerSession) handleServerRequest(probe map[string]json.RawMessage) {
	rawID := probe["id"]
	var method string
	if err := json.Unmarshal(probe["method"], &method); err != nil {
		return
	}
	params := probe["params"]

	switch method {
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		s.handleApprovalRequest(rawID, method, params)
	case "item/permissions/requestApproval":
		s.handlePermissionsApproval(rawID, params)
	case "item/tool/requestUserInput":
		s.handleRequestUserInput(rawID, params)
	case "item/tool/call":
		s.handleDynamicToolCall(rawID, params)
	default:
		_ = s.writeJSON(map[string]any{
			"jsonrpc": "2.0", "id": rawID,
			"error": map[string]any{"code": -32601, "message": "method not found"},
		})
	}
}

func (s *appServerSession) handleApprovalRequest(rawID json.RawMessage, method string, paramsRaw json.RawMessage) {
	requestID := string(rawID)
	var params map[string]any
	if err := json.Unmarshal(paramsRaw, &params); err != nil {
		return
	}

	toolName, toolInput := method, appServerJSON(params)
	switch method {
	case "item/commandExecution/requestApproval":
		toolName = "Bash"
		if cmd, _ := params["command"].(string); cmd != "" {
			toolInput = cmd
			if cwd, _ := params["cwd"].(string); cwd != "" {
				toolInput += "\n(in " + cwd + ")"
			}
		}
	case "item/fileChange/requestApproval":
		toolName = "Patch"
		if reason, _ := params["reason"].(string); reason != "" {
			toolInput = reason
		}
	}

	s.offerApproval(rawID, paramsRaw, core.Event{
		Type:         core.EventPermissionRequest,
		RequestID:    requestID,
		ToolName:     toolName,
		ToolInput:    toolInput,
		ToolInputRaw: params,
	}, func(result core.PermissionResult) any {
		decision := "decline"
		if result.Behavior == "allow" {
			decision = "accept"
		}
		return map[string]any{"decision": decision}
	})
}

func (s *appServerSession) handlePermissionsApproval(rawID json.RawMessage, paramsRaw json.RawMessage) {
	requestID := string(rawID)
	var params map[string]any
	if err := json.Unmarshal(paramsRaw, &params); err != nil {
		return
	}

	s.offerApproval(rawID, paramsRaw, core.Event{
		Type:         core.EventPermissionRequest,
		RequestID:    requestID,
		ToolName:     "Permissions",
		ToolInput:    appServerJSON(params),
		ToolInputRaw: params,
	}, func(result core.PermissionResult) any {
		if result.Behavior == "allow" {
			perms := params["permissions"]
			if perms == nil {
				perms = map[string]any{}
			}
			return map[string]any{"permissions": perms, "scope": "turn"}
		}
		return map[string]any{"permissions": map[string]any{}}
	})
}

func (s *appServerSession) handleRequestUserInput(rawID json.RawMessage, paramsRaw json.RawMessage) {
	requestID := string(rawID)
	var params appServerRequestUserInputParams
	if err := json.Unmarshal(paramsRaw, &params); err != nil {
		_ = s.writeJSON(map[string]any{
			"jsonrpc": "2.0", "id": rawID,
			"error": map[string]any{"code": -32602, "message": "invalid params"},
		})
		return
	}

	questions := appServerRequestUserInputQuestions(params.Questions)
	if len(questions) == 0 {
		_ = s.writeJSON(map[string]any{
			"jsonrpc": "2.0", "id": rawID,
			"result": appServerRequestUserInputResponse{Answers: map[string]appServerRequestUserInputAnswer{}},
		})
		return
	}

	rawInput := appServerRequestUserInputRawInput(params)
	s.offerApproval(rawID, paramsRaw, core.Event{
		Type:         core.EventPermissionRequest,
		RequestID:    requestID,
		ToolName:     "AskUserQuestion",
		ToolInput:    appServerJSON(rawInput),
		ToolInputRaw: rawInput,
		Questions:    questions,
	}, func(result core.PermissionResult) any {
		return appServerRequestUserInputResponseFromResult(params.Questions, result)
	})
}

func (s *appServerSession) handleDynamicToolCall(rawID json.RawMessage, paramsRaw json.RawMessage) {
	_ = s.writeJSON(map[string]any{
		"jsonrpc": "2.0", "id": rawID,
		"result": map[string]any{
			"success":      false,
			"contentItems": []map[string]any{{"type": "inputText", "text": "tool not available on this client"}},
		},
	})
}

func appServerRequestUserInputQuestions(input []appServerRequestUserInputQuestion) []core.UserQuestion {
	questions := make([]core.UserQuestion, 0, len(input))
	for _, in := range input {
		questionText := strings.TrimSpace(in.Question)
		if questionText == "" {
			continue
		}
		q := core.UserQuestion{
			Question: questionText,
			Header:   strings.TrimSpace(in.Header),
		}
		for _, opt := range in.Options {
			q.Options = append(q.Options, core.UserQuestionOption{
				Label:       strings.TrimSpace(opt.Label),
				Description: strings.TrimSpace(opt.Description),
			})
		}
		questions = append(questions, q)
	}
	return questions
}

func appServerRequestUserInputRawInput(params appServerRequestUserInputParams) map[string]any {
	questions := make([]any, 0, len(params.Questions))
	for _, in := range params.Questions {
		q := map[string]any{
			"id":       in.ID,
			"header":   in.Header,
			"question": in.Question,
			"isOther":  in.IsOther,
			"isSecret": in.IsSecret,
			"options":  appServerRequestUserInputRawOptions(in.Options),
		}
		questions = append(questions, q)
	}
	return map[string]any{
		"threadId":  params.ThreadID,
		"turnId":    params.TurnID,
		"itemId":    params.ItemID,
		"questions": questions,
	}
}

func appServerRequestUserInputRawOptions(options []appServerRequestUserInputOption) []any {
	out := make([]any, 0, len(options))
	for _, opt := range options {
		out = append(out, map[string]any{
			"label":       opt.Label,
			"description": opt.Description,
		})
	}
	return out
}

func appServerRequestUserInputResponseFromResult(questions []appServerRequestUserInputQuestion, result core.PermissionResult) appServerRequestUserInputResponse {
	response := appServerRequestUserInputResponse{Answers: map[string]appServerRequestUserInputAnswer{}}
	if !strings.EqualFold(result.Behavior, "allow") {
		return response
	}

	answersRaw, _ := result.UpdatedInput["answers"].(map[string]any)
	if len(answersRaw) == 0 {
		return response
	}

	for _, q := range questions {
		id := strings.TrimSpace(q.ID)
		text := strings.TrimSpace(q.Question)
		if id == "" || text == "" {
			continue
		}
		values := appServerRequestUserInputAnswerValues(answersRaw[text])
		if len(values) == 0 {
			continue
		}
		response.Answers[id] = appServerRequestUserInputAnswer{Answers: values}
	}
	return response
}

func appServerRequestUserInputAnswerValues(raw any) []string {
	switch v := raw.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return nil
		}
		return []string{v}
	case []string:
		values := make([]string, 0, len(v))
		for _, s := range v {
			if strings.TrimSpace(s) != "" {
				values = append(values, s)
			}
		}
		return values
	case []any:
		values := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				values = append(values, s)
			}
		}
		return values
	case map[string]any:
		return appServerRequestUserInputAnswerValues(v["answers"])
	case appServerRequestUserInputAnswer:
		return appServerRequestUserInputAnswerValues(v.Answers)
	default:
		return nil
	}
}

func (s *appServerSession) Events() <-chan core.Event {
	return s.events
}

func (s *appServerSession) CurrentSessionID() string {
	v, _ := s.threadID.Load().(string)
	return v
}

func (s *appServerSession) GetWorkDir() string {
	s.runtimeMu.RLock()
	defer s.runtimeMu.RUnlock()
	return s.workDir
}

func (s *appServerSession) GetModel() string {
	s.runtimeMu.RLock()
	defer s.runtimeMu.RUnlock()
	return strings.TrimSpace(s.model)
}

func (s *appServerSession) GetReasoningEffort() string {
	s.runtimeMu.RLock()
	defer s.runtimeMu.RUnlock()
	return strings.TrimSpace(s.effort)
}

func (s *appServerSession) GetUsage(ctx context.Context) (*core.UsageReport, error) {
	if err := s.refreshUsage(ctx); err != nil {
		if cached := s.cachedUsage(); cached != nil {
			return cached, nil
		}
		return nil, err
	}
	if cached := s.cachedUsage(); cached != nil {
		return cached, nil
	}
	return nil, fmt.Errorf("codex app-server usage unavailable")
}

func (s *appServerSession) GetContextUsage() *core.ContextUsage {
	return s.cachedContextUsage()
}

func (s *appServerSession) Alive() bool {
	return s.alive.Load()
}

// SetWorkStateCallback installs an optional state-change observer. It does not
// start a goroutine or issue an RPC. The observer may read GoalTurnRunning,
// GetGoal and PendingMidTurnMessages, and should return promptly. Callers must
// take their initial snapshot after registration; notifications are hints to
// reread current state, not a history of every intermediate state.
func (s *appServerSession) SetWorkStateCallback(callback func()) {
	s.workStateMu.Lock()
	s.workStateCallback = callback
	s.workStateMu.Unlock()
}

// notifyWorkStateChanged must be called after releasing backend state and
// deferred-delivery locks. The callback lock is also released before calling
// out so that observers can replace or remove themselves safely.
func (s *appServerSession) notifyWorkStateChanged() {
	s.workStateMu.RLock()
	callback := s.workStateCallback
	s.workStateMu.RUnlock()
	if callback != nil {
		callback()
	}
}

func (s *appServerSession) Close() error {
	s.stopTransport(context.Canceled)
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}

	s.closeOnce.Do(func() {
		s.eventMu.Lock()
		if s.deliveryClosed {
			s.eventMu.Unlock()
			return
		}
		s.deliveryClosed = true
		done := s.deliveryDone
		if done != nil {
			close(s.deliveryStop)
		}
		s.eventMu.Unlock()
		if done != nil {
			<-done
		}
		if s.events != nil {
			close(s.events)
		}
	})
	s.notifyWorkStateChanged()
	return nil
}

func (s *appServerSession) readLoop(r io.Reader) {
	defer func() {
		if s.stdout != nil {
			_ = s.stdout.Close()
		}
		s.sealTransportEvents()
		s.wg.Done()
		s.notifyWorkStateChanged()
	}()
	scanner := bufio.NewScanner(r)
	scanBuf := make([]byte, 0, 64*1024)
	const maxLineSize = 10 * 1024 * 1024 // 10MB
	scanner.Buffer(scanBuf, maxLineSize)

	for scanner.Scan() {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		data := scanner.Bytes()

		var probe map[string]json.RawMessage
		if err := json.Unmarshal(data, &probe); err != nil {
			slog.Debug("codex app-server: invalid JSON", "error", err)
			continue
		}

		_, hasID := probe["id"]
		_, hasMethod := probe["method"]

		switch {
		case hasID && !hasMethod:
			// Response to one of our requests.
			var resp rpcResponseEnvelope
			if err := json.Unmarshal(data, &resp); err != nil {
				slog.Debug("codex app-server: bad response envelope", "error", err)
				continue
			}
			s.handleResponse(resp)

		case hasID && hasMethod:
			// Server-initiated request that requires a response (e.g. approval).
			s.handleServerRequest(probe)

		default:
			// Notification (no id).
			var notif rpcNotificationEnvelope
			if err := json.Unmarshal(data, &notif); err != nil {
				slog.Debug("codex app-server: bad notification envelope", "error", err)
				continue
			}
			if s.CurrentSessionID() == "" && (strings.HasPrefix(notif.Method, "turn/") || strings.HasPrefix(notif.Method, "item/") || strings.HasPrefix(notif.Method, "thread/goal/")) {
				s.earlyBytes += len(data)
				if s.earlyBytes > maxLineSize || len(s.early) >= 128 {
					s.stopTransport(errors.New("too many notifications before thread binding"))
					return
				}
				s.early = append(s.early, notif)
				continue
			}
			s.handleNotification(notif.Method, notif.Params)
		}
	}

	err := scanner.Err()
	if err == nil {
		s.procMu.Lock()
		err = s.exitErr
		s.procMu.Unlock()
		if err == nil {
			err = io.EOF
		}
	} else if errors.Is(err, bufio.ErrTooLong) {
		err = fmt.Errorf("codex app-server line exceeds max size (%d bytes): %w", maxLineSize, err)
	}
	s.stopTransport(fmt.Errorf("codex app-server connection closed: %w", err))
}

func (s *appServerSession) stderrLoop(r io.Reader) {
	defer s.wg.Done()
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		slog.Debug("codex app-server stderr", "line", line)
	}
	if err := scanner.Err(); err != nil && s.ctx.Err() == nil {
		slog.Debug("codex app-server stderr read failed", "error", err)
	}
}

func (s *appServerSession) waitLoop() {
	defer func() {
		s.wg.Done()
		s.notifyWorkStateChanged()
	}()

	s.procMu.Lock()
	cmd := s.cmd
	s.procMu.Unlock()
	if cmd == nil {
		return
	}

	err := cmd.Wait()
	if err != nil {
		err = fmt.Errorf("codex app-server exited: %w", err)
		if s.ctx.Err() == nil {
			slog.Warn("codex app-server exited unexpectedly", "error", err)
		}
	} else {
		err = io.EOF
	}
	s.procMu.Lock()
	s.exitErr = err
	s.procMu.Unlock()
	if s.stdout == nil {
		s.stopTransport(err)
		return
	}
	// The reader settles the transport after processing the final frames.
	// A descendant inheriting stdout cannot hold the stream open indefinitely.
	timer := time.AfterFunc(time.Second, func() { s.stopTransport(err) })
	<-s.ctx.Done()
	timer.Stop()
}

func (s *appServerSession) handleResponse(resp rpcResponseEnvelope) {
	id, ok := rpcIDToInt64(resp.ID)
	if !ok {
		return
	}

	s.pendingMu.Lock()
	req, ok := s.pending[id]
	if !ok || time.Now().After(req.deadline) || s.ctx != nil && s.ctx.Err() != nil {
		// Cancellation/timeout still owns removal and transport cleanup.
		s.pendingMu.Unlock()
		return
	}
	started := false
	if resp.Error == nil {
		switch {
		case req.method == "turn/steer":
			if len(resp.Result) == 0 || string(resp.Result) == "null" {
				resp.failure = errors.New("turn/steer acknowledgement missing result")
			}
		case req.start:
			var result turnStartResponse
			if err := json.Unmarshal(resp.Result, &result); err != nil || strings.TrimSpace(result.Turn.ID) == "" {
				resp.failure = errors.New("invalid turn/start response: missing turn id")
			} else if req.turnID != "" && req.turnID != result.Turn.ID {
				resp.failure = errors.New("invalid turn/start response: unexpected turn id")
			} else if fresh, err := s.beginTurn(result.Turn.ID); err != nil {
				// This is a response to a written request, not a safe local retry.
				resp.failure = errors.New(err.Error())
			} else if !fresh && req.turnID == "" {
				// A completion before the reply is valid only for this request's
				// own bound turn. A previous request's ID cannot start a new turn.
				resp.failure = errors.New("invalid turn/start response: recycled turn id")
			} else {
				started = fresh
			}
		case req.goal:
			resp.failure = s.acceptGoalResponse(resp.Result)
		}
	}
	// Do not let a future start adopt a late turn whose response was invalid.
	unknown := req.native && req.turnID == "" && resp.failure != nil
	if unknown {
		s.sealed = true
	}
	if req.ticket != nil {
		req.ticket.responseLocked(req, &resp)
	}
	resp.accepted = req.ticket == nil && req.turnID != ""
	delete(s.pending, id)
	resp.completed = req.ticket == nil && req.completed
	s.pendingMu.Unlock()
	if (req.method == "thread/start" || req.method == "thread/resume") && resp.Error == nil {
		resp.failure = s.bindThread(req.method, req.resumeID, resp.Result)
	}
	if unknown {
		s.stopTransport(resp.failure)
	}
	// Only the owner removing this ID can publish its response.
	req.ch <- resp
	if started {
		s.wakeTurn()
		// Send or the deferred worker publishes work state outside delivery locks.
	} else if req.native {
		// A completed turn may already have woken a worker that then
		// requeued its input behind this still-pending start request.
		s.signalDeferredMessages()
	}
}

// A notification may precede either kind of start response. Registration,
// first binding and completion share pendingMu, always before stateMu.
func (s *appServerSession) beginNotifiedTurn(id string) bool {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.transportEnded || s.sealed {
		return false
	}
	fresh, err := s.beginTurn(id)
	if err != nil && s.ticket != nil && s.ticket.writing && !s.ticket.settled {
		s.ticket.decideLocked(errors.New("codex: multiple competing turn starts"), true)
	}
	if fresh {
		if s.ticket != nil {
			s.ticket.startedLocked(id)
		}
		for key, req := range s.pending {
			if req.native && req.turnID == "" && (req.ticket == nil || req.ticket.writing) {
				req.turnID = id
				s.pending[key] = req
				break
			}
		}
	}
	return fresh
}

// A native Goal turn may not have a local turn/start request. Both paths
// run on readLoop; neither can displace a running turn or replay a closed ID.
func (s *appServerSession) beginTurn(id string) (bool, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if _, done := s.finishedTurns[id]; done || id == s.currentTurn {
		return false, nil
	}
	if s.currentTurn != "" {
		return false, errTurnBusy
	}
	s.currentTurn = id
	s.lastNativeTurnActivity = time.Now()
	s.turnSequence++
	s.turnUnsteerable = false
	s.pendingMsgs = s.pendingMsgs[:0]
	return true, nil
}

func (s *appServerSession) wakeTurn() {
	s.storeContextUsage(nil)
	s.stopDeferredWatchdog()
	s.signalDeferredMessages()
}

func (s *appServerSession) ownsThread(id string) bool {
	return id != "" && id == s.CurrentSessionID()
}

func (s *appServerSession) ownsTurn(thread, turn string) bool {
	if !s.ownsThread(thread) || turn == "" {
		return false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.currentTurn == turn
}

func (s *appServerSession) handleNotification(method string, paramsRaw json.RawMessage) {
	if s.ctx != nil && s.ctx.Err() != nil {
		return
	}
	switch method {
	case "turn/started":
		var notif turnNotification
		if json.Unmarshal(paramsRaw, &notif) != nil || !s.ownsThread(notif.ThreadID) || strings.TrimSpace(notif.Turn.ID) == "" {
			return
		}
		if s.beginNotifiedTurn(notif.Turn.ID) {
			s.wakeTurn()
			s.notifyWorkStateChanged()
		}

	case "item/started":
		var notif itemNotification
		if err := json.Unmarshal(paramsRaw, &notif); err == nil && s.ownsTurn(notif.ThreadID, notif.TurnID) {
			kind, _ := notif.Item["type"].(string)
			if kind == "enteredReviewMode" || kind == "contextCompaction" {
				s.stateMu.Lock()
				s.turnUnsteerable = true
				s.stateMu.Unlock()
			}
			s.handleItemStarted(notif.Item)
		}

	case "item/completed":
		var notif itemNotification
		if err := json.Unmarshal(paramsRaw, &notif); err == nil && s.ownsTurn(notif.ThreadID, notif.TurnID) {
			s.handleItemCompleted(notif.Item)
		}

	case "turn/completed":
		var notif turnNotification
		if json.Unmarshal(paramsRaw, &notif) != nil || !s.ownsTurn(notif.ThreadID, notif.Turn.ID) {
			return
		}
		var failure error
		if notif.Turn.Error != nil || strings.EqualFold(strings.TrimSpace(notif.Turn.Status), "failed") {
			msg := ""
			if notif.Turn.Error != nil {
				msg = strings.TrimSpace(notif.Turn.Error.Message)
			}
			failure = core.ErrTurnFailedWithoutDetails
			if msg != "" {
				failure = errors.New(msg)
			}
		}
		s.finishTurn(failure)

	case "thread/status/changed", "error":
		// Idle has no turn identity or outcome. Per-turn errors may retry.
		// Only turn/completed carries the authoritative outcome. Transport
		// failures are reported separately by readLoop and waitLoop.
		return

	case "thread/goal/updated":
		var notif threadGoalNotification
		if json.Unmarshal(paramsRaw, &notif) != nil || !s.ownsThread(notif.ThreadID) ||
			(notif.Goal.ThreadID != "" && notif.Goal.ThreadID != notif.ThreadID) ||
			(notif.TurnID != "" && !s.ownsTurn(notif.ThreadID, notif.TurnID)) {
			return
		}
		s.pendingMu.Lock()
		if t := s.ticket; t != nil && !t.settled && t.writing && t.goal != "" && notif.TurnID != "" {
			if notif.Goal.Objective != t.goal || notif.TurnID != t.turn {
				t.decideLocked(errors.New("goal identity conflict"), true)
			} else {
				t.evidence = notif.TurnID
				t.maybeGoalLocked()
			}
		}
		s.pendingMu.Unlock()
		s.handleGoalUpdated(notif.Goal)

	case "thread/goal/cleared":
		var notif struct {
			ThreadID string `json:"threadId"`
		}
		if json.Unmarshal(paramsRaw, &notif) != nil || !s.ownsThread(notif.ThreadID) {
			return
		}
		s.goalMu.Lock()
		discard := false
		if s.goalClearPending > 0 {
			s.goalClearPending--
			discard = s.goalSetAfterClear
		} else if s.goalClearInFlight {
			// The reader can process the notification before ClearGoal
			// receives the response, despite the wire ordering.
			s.goalClearEarly = true
		}
		if !discard {
			s.goalObjective, s.goalStatus, s.goalTokensUsed = "", "", 0
		}
		s.goalMu.Unlock()
		s.signalDeferredMessages()
		s.notifyWorkStateChanged()

	case "account/rateLimits/updated":
		var notif appServerRateLimitsResponse
		if err := json.Unmarshal(paramsRaw, &notif); err == nil {
			s.storeUsage(mapAppServerRateLimits(notif))
		}

	case "thread/tokenUsage/updated":
		var notif appServerThreadTokenUsageNotification
		if err := json.Unmarshal(paramsRaw, &notif); err == nil && s.ownsTurn(notif.ThreadID, notif.TurnID) {
			s.storeContextUsage(mapAppServerTokenUsage(notif))
		}

	}
}

func (s *appServerSession) handleItemStarted(item map[string]any) {
	itemType, _ := item["type"].(string)
	if itemType == "" {
		return
	}

	switch itemType {
	case "agentMessage", "reasoning", "userMessage", "plan", "hookPrompt", "contextCompaction":
		return
	}

	s.flushPendingAsThinking()

	switch itemType {
	case "commandExecution":
		command, _ := item["command"].(string)
		s.emit(core.Event{Type: core.EventToolUse, ToolName: "Bash", ToolInput: command})

	case "mcpToolCall":
		server, _ := item["server"].(string)
		tool, _ := item["tool"].(string)
		name := strings.Trim(strings.Join([]string{server, tool}, ":"), ":")
		s.emit(core.Event{Type: core.EventToolUse, ToolName: "MCP", ToolInput: name + "\n" + appServerJSON(item["arguments"])})

	case "webSearch":
		query, _ := item["query"].(string)
		s.emit(core.Event{Type: core.EventToolUse, ToolName: "WebSearch", ToolInput: query})

	case "dynamicToolCall":
		tool, _ := item["tool"].(string)
		s.emit(core.Event{Type: core.EventToolUse, ToolName: tool, ToolInput: appServerJSON(item["arguments"])})

	case "fileChange":
		s.emit(core.Event{Type: core.EventToolUse, ToolName: "Patch", ToolInput: appServerJSON(item["changes"])})
	}
}

func (s *appServerSession) handleItemCompleted(item map[string]any) {
	itemType, _ := item["type"].(string)
	if itemType == "" {
		return
	}

	switch itemType {
	case "reasoning":
		text := appServerReasoningText(item)
		if text != "" {
			s.emit(core.Event{Type: core.EventThinking, Content: text})
		}

	case "agentMessage":
		text, _ := item["text"].(string)
		if strings.TrimSpace(text) != "" {
			s.stateMu.Lock()
			s.pendingMsgs = append(s.pendingMsgs, text)
			s.stateMu.Unlock()
		}

	case "commandExecution":
		command, _ := item["command"].(string)
		status, _ := item["status"].(string)
		output, _ := item["aggregatedOutput"].(string)
		exitCode, hasExitCode := toInt(item["exitCode"])
		var exitCodePtr *int
		if hasExitCode {
			exitCodePtr = &exitCode
		}
		success := appServerToolSuccess(status, exitCodePtr)
		s.emit(core.Event{
			Type:         core.EventToolResult,
			ToolName:     "Bash",
			ToolInput:    command,
			ToolResult:   truncate(strings.TrimSpace(output), 500),
			ToolStatus:   strings.TrimSpace(status),
			ToolExitCode: exitCodePtr,
			ToolSuccess:  &success,
		})

	case "mcpToolCall":
		tool, _ := item["tool"].(string)
		status, _ := item["status"].(string)
		result := appServerJSON(item["result"])
		if errText := appServerJSON(item["error"]); strings.TrimSpace(errText) != "" && result == "" {
			result = errText
		}
		success := appServerToolSuccess(status, nil)
		s.emit(core.Event{
			Type:        core.EventToolResult,
			ToolName:    tool,
			ToolResult:  truncate(strings.TrimSpace(result), 500),
			ToolStatus:  strings.TrimSpace(status),
			ToolSuccess: &success,
		})

	case "webSearch":
		query, _ := item["query"].(string)
		s.emit(core.Event{
			Type:       core.EventToolResult,
			ToolName:   "WebSearch",
			ToolResult: truncate(strings.TrimSpace(query), 500),
		})

	case "dynamicToolCall":
		tool, _ := item["tool"].(string)
		status, _ := item["status"].(string)
		result := appServerDynamicToolText(item["contentItems"])
		success := appServerToolSuccess(status, nil)
		s.emit(core.Event{
			Type:        core.EventToolResult,
			ToolName:    tool,
			ToolResult:  truncate(strings.TrimSpace(result), 500),
			ToolStatus:  strings.TrimSpace(status),
			ToolSuccess: &success,
		})
	}
}

func appServerReasoningText(item map[string]any) string {
	var parts []string
	if summary, ok := item["summary"].([]any); ok {
		for _, entry := range summary {
			if text, ok := entry.(string); ok && strings.TrimSpace(text) != "" {
				parts = append(parts, text)
			}
		}
	}
	if len(parts) == 0 {
		if content, ok := item["content"].([]any); ok {
			for _, entry := range content {
				if text, ok := entry.(string); ok && strings.TrimSpace(text) != "" {
					parts = append(parts, text)
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func appServerDynamicToolText(raw any) string {
	items, ok := raw.([]any)
	if !ok {
		return appServerJSON(raw)
	}
	var parts []string
	for _, entry := range items {
		m, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if text, _ := m["text"].(string); strings.TrimSpace(text) != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return appServerJSON(raw)
	}
	return strings.Join(parts, "\n")
}

func appServerToolSuccess(status string, exitCode *int) bool {
	s := strings.ToLower(strings.TrimSpace(status))
	if exitCode != nil {
		return *exitCode == 0
	}
	return s == "completed" || s == "success" || s == "succeeded" || s == "ok"
}

func mapAppServerRateLimits(payload appServerRateLimitsResponse) *core.UsageReport {
	report := &core.UsageReport{Provider: "codex"}

	var snapshots []appServerRateLimitSnapshot
	if len(payload.RateLimitsByLimitID) > 0 {
		keys := make([]string, 0, len(payload.RateLimitsByLimitID))
		for key := range payload.RateLimitsByLimitID {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			snapshots = append(snapshots, payload.RateLimitsByLimitID[key])
		}
	} else if payload.RateLimits.LimitID != "" || payload.RateLimits.Primary != nil || payload.RateLimits.Secondary != nil || payload.RateLimits.Credits != nil {
		snapshots = append(snapshots, payload.RateLimits)
	}

	for _, snapshot := range snapshots {
		if report.Plan == "" && strings.TrimSpace(snapshot.PlanType) != "" {
			report.Plan = strings.TrimSpace(snapshot.PlanType)
		}
		if report.Credits == nil && snapshot.Credits != nil {
			report.Credits = &core.UsageCredits{
				HasCredits: snapshot.Credits.HasCredits,
				Unlimited:  snapshot.Credits.Unlimited,
			}
			if snapshot.Credits.Balance != nil {
				report.Credits.Balance = strings.TrimSpace(*snapshot.Credits.Balance)
			}
		}

		windows := appServerUsageWindows(snapshot)
		if len(windows) == 0 {
			continue
		}
		limitReached := false
		for _, window := range windows {
			if window.UsedPercent >= 100 {
				limitReached = true
				break
			}
		}

		report.Buckets = append(report.Buckets, core.UsageBucket{
			Name:         appServerBucketName(snapshot),
			Allowed:      !limitReached,
			LimitReached: limitReached,
			Windows:      windows,
		})
	}

	return report
}

func appServerBucketName(snapshot appServerRateLimitSnapshot) string {
	if name := strings.TrimSpace(snapshot.LimitName); name != "" {
		return name
	}
	if id := strings.TrimSpace(snapshot.LimitID); id != "" {
		return id
	}
	return "Rate limit"
}

func appServerUsageWindows(snapshot appServerRateLimitSnapshot) []core.UsageWindow {
	var windows []core.UsageWindow
	if snapshot.Primary != nil {
		windows = append(windows, appServerUsageWindow("Primary", snapshot.Primary))
	}
	if snapshot.Secondary != nil {
		windows = append(windows, appServerUsageWindow("Secondary", snapshot.Secondary))
	}
	return windows
}

func appServerUsageWindow(name string, window *appServerRateLimitWindow) core.UsageWindow {
	resetAfter := 0
	if window != nil && window.ResetsAt > 0 {
		resetAfter = int(time.Until(time.Unix(window.ResetsAt, 0)).Seconds())
		if resetAfter < 0 {
			resetAfter = 0
		}
	}
	return core.UsageWindow{
		Name:              name,
		UsedPercent:       window.UsedPercent,
		WindowSeconds:     window.WindowDurationMins * 60,
		ResetAfterSeconds: resetAfter,
		ResetAtUnix:       window.ResetsAt,
	}
}

func cloneUsageReport(report *core.UsageReport) *core.UsageReport {
	if report == nil {
		return nil
	}
	cloned := *report
	if len(report.Buckets) > 0 {
		cloned.Buckets = make([]core.UsageBucket, len(report.Buckets))
		for i, bucket := range report.Buckets {
			cloned.Buckets[i] = bucket
			if len(bucket.Windows) > 0 {
				cloned.Buckets[i].Windows = append([]core.UsageWindow(nil), bucket.Windows...)
			}
		}
	}
	if report.Credits != nil {
		credits := *report.Credits
		cloned.Credits = &credits
	}
	return &cloned
}

func normalizeRuntimeReasoningEffort(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return ""
	case "med":
		return "medium"
	case "x-high", "very-high":
		return "xhigh"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func stringValue(v *string) string {
	if v == nil {
		return ""
	}
	return strings.TrimSpace(*v)
}

func appServerJSON(v any) string {
	if v == nil {
		return ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	s := strings.TrimSpace(string(b))
	if s == "null" || s == "{}" || s == "[]" || s == `""` {
		return ""
	}
	return s
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	case json.Number:
		i, err := n.Int64()
		if err == nil {
			return int(i), true
		}
	}
	return 0, false
}

func rpcIDToInt64(v any) (int64, bool) {
	switch id := v.(type) {
	case float64:
		return int64(id), true
	case int64:
		return id, true
	case int:
		return int64(id), true
	case json.Number:
		i, err := id.Int64()
		return i, err == nil
	}
	return 0, false
}

func (s *appServerSession) finishTurn(failure error) {
	s.pendingMu.Lock()
	s.stateMu.Lock()
	if s.transportEnded || s.currentTurn == "" {
		s.stateMu.Unlock()
		s.pendingMu.Unlock()
		return
	}
	if s.finishedTurns == nil {
		s.finishedTurns = make(map[string]struct{})
	}
	turnID := s.currentTurn
	s.finishedTurns[turnID] = struct{}{}
	retiring := s.retireApprovals(turnID)
	s.currentTurn = ""
	if failure != nil {
		s.pendingMsgs = nil
	}
	s.turnCompletions++
	s.lastTurnCompletedAt = time.Now()
	s.lastNativeTurnActivity = s.lastTurnCompletedAt
	s.stateMu.Unlock()
	if t := s.ticket; t != nil && t.goal != "" && !t.settled && t.turn == turnID && !t.first && (t.evidence == "" || t.previousGoal == t.goal) {
		t.decideLocked(errors.New("goal ended without evidence"), true)
	}
	for id, req := range s.pending {
		if req.native && req.turnID == turnID {
			req.completed = true
			s.pending[id] = req
		}
	}
	s.pendingMu.Unlock()
	denyApprovals(retiring)
	if failure != nil {
		s.emit(core.Event{Type: core.EventError, Error: failure, Done: true})
	} else {
		s.flushPendingAsText()
		s.emit(core.Event{Type: core.EventResult, SessionID: s.CurrentSessionID(), Done: true})
	}
	// A goal status change that arrived mid-turn must be announced only after
	// this turn's text has been delivered: codex marks the goal complete a few
	// seconds before the (check) turn itself completes.
	s.flushGoalNotice(false)
	s.signalDeferredMessages()
	s.notifyWorkStateChanged()
}

// NativeTurnProgress retains completed-but-not-yet-delivered turns, including
// a new turn which starts before the previous completion callback is observed.
func (s *appServerSession) NativeTurnProgress() (uint64, bool) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.turnCompletions, s.currentTurn != ""
}

// LastNativeTurnActivity is the most recent native start/completion or new
// goal-set time. Topic admission uses it for its goal-only idle deadline.
func (s *appServerSession) LastNativeTurnActivity() time.Time {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.lastNativeTurnActivity
}

// ── GoalController ────────────────────────────────────────────

func (s *appServerSession) GoalTurnRunning() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.currentTurn != ""
}
func (s *appServerSession) GoalResumeNotice() string {
	s.goalMu.Lock()
	defer s.goalMu.Unlock()
	return s.resumeGoal
}
func (s *appServerSession) AckGoalResumeNotice(objective string) {
	s.goalMu.Lock()
	defer s.goalMu.Unlock()
	if objective != "" && s.resumeGoal == objective {
		s.resumeGoal = ""
	}
}

func (s *appServerSession) SetGoal(objective string) (core.GoalInfo, error) {
	info, err := s.setGoal(objective)
	if err == nil {
		s.notifyWorkStateChanged()
	}
	return info, err
}

// setGoal leaves notification to its caller, including the deferred worker
// which must release queueDeliveryMu before notifying observers.
func (s *appServerSession) setGoal(objective string) (core.GoalInfo, error) {
	return s.setGoalInput(objective, nil)
}
func (s *appServerSession) setGoalInput(objective string, t *nativeStart) (core.GoalInfo, error) {
	threadID := s.CurrentSessionID()
	if threadID == "" {
		return core.GoalInfo{}, fmt.Errorf("codex app-server thread id is empty")
	}
	var resp threadGoalSetResponse
	params := map[string]any{"threadId": threadID, "objective": objective, "status": "active", "origin": "user"}
	if err := s.requestInput("thread/goal/set", params, &resp, appServerRequestTimeout, t); err != nil {
		return core.GoalInfo{}, err
	}
	return core.GoalInfo{Objective: resp.Goal.Objective, Status: resp.Goal.Status, TokensUsed: resp.Goal.TokensUsed}, nil
}

// Update the cache in wire order before releasing the start reservation. A
// later goal/updated notification must not be undone when SetGoal wakes.
func (s *appServerSession) acceptGoalResponse(raw json.RawMessage) error {
	var resp threadGoalSetResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode thread/goal/set response: %w", err)
	}
	g := resp.Goal
	if strings.TrimSpace(g.Objective) == "" || strings.TrimSpace(g.Status) == "" || (g.ThreadID != "" && g.ThreadID != s.CurrentSessionID()) {
		return errors.New("invalid thread/goal/set response: missing or mismatched goal")
	}
	s.goalMu.Lock()
	s.goalSetAfterClear = true
	s.goalObjective, s.goalStatus, s.goalTokensUsed = g.Objective, g.Status, g.TokensUsed
	s.goalMu.Unlock()
	s.stateMu.Lock()
	s.lastNativeTurnActivity = time.Now()
	s.stateMu.Unlock()
	return nil
}

// GetGoal returns the cached state; it never performs a round-trip.
func (s *appServerSession) GetGoal() core.GoalInfo {
	s.goalMu.Lock()
	defer s.goalMu.Unlock()
	return core.GoalInfo{Objective: s.goalObjective, Status: s.goalStatus, TokensUsed: s.goalTokensUsed}
}

func (s *appServerSession) ClearGoal() error {
	_, notify := s.CancelQueuedGoals()
	notify()
	return s.ClearGoalAfterQueue()
}

// ClearGoalAfterQueue is called by the engine after it atomically retired
// the old deferred epoch. Do not clear messages admitted in the new epoch.
func (s *appServerSession) ClearGoalAfterQueue() error {
	threadID := s.CurrentSessionID()
	if threadID == "" {
		return fmt.Errorf("codex app-server thread id is empty")
	}
	s.goalMu.Lock()
	s.goalClearInFlight = true
	s.goalClearEarly = false
	s.goalMu.Unlock()
	var resp threadGoalClearResponse
	err := s.request("thread/goal/clear", map[string]any{"threadId": threadID, "origin": "user"}, &resp)
	s.goalMu.Lock()
	if err == nil {
		if resp.Cleared && !s.goalClearEarly {
			s.goalClearPending++
		}
		s.goalSetAfterClear = false
		s.goalObjective, s.goalStatus, s.goalTokensUsed = "", "", 0
	}
	s.goalClearInFlight = false
	s.goalClearEarly = false
	s.goalMu.Unlock()
	if err == nil {
		s.notifyWorkStateChanged()
	}
	return err
}

func (s *appServerSession) storeGoal(g threadGoal) {
	s.goalMu.Lock()
	newActive := strings.EqualFold(g.Status, "active") && (!strings.EqualFold(s.goalStatus, "active") || s.goalObjective != g.Objective)
	s.goalObjective, s.goalStatus, s.goalTokensUsed = g.Objective, g.Status, g.TokensUsed
	s.goalMu.Unlock()
	if newActive {
		s.stateMu.Lock()
		s.lastNativeTurnActivity = time.Now()
		s.stateMu.Unlock()
	}
	s.notifyWorkStateChanged()
}

// handleGoalUpdated mirrors a thread/goal/updated notification. A terminal
// status (the goal will not start another round) becomes a one-line notice,
// held back until the running turn's text has been delivered: codex marks the
// goal complete seconds before that turn completes.
func (s *appServerSession) handleGoalUpdated(g threadGoal) {
	s.goalMu.Lock()
	changed := !strings.EqualFold(s.goalStatus, g.Status)
	s.goalMu.Unlock()
	s.storeGoal(g)
	s.signalDeferredMessages()
	if !changed {
		return
	}
	var notice string
	switch strings.ToLower(g.Status) {
	case "complete":
		notice = fmt.Sprintf("goal 已达成：%s\n可以发 /goal clear 清除。", g.Objective)
	case "paused":
		notice = fmt.Sprintf("goal 已暂停：%s", g.Objective)
	case "blocked", "usagelimited", "budgetlimited":
		notice = fmt.Sprintf("goal 已停止（%s）：%s", g.Status, g.Objective)
	default:
		return
	}
	s.stateMu.Lock()
	busy := s.currentTurn != ""
	s.stateMu.Unlock()
	if busy {
		s.goalMu.Lock()
		s.goalNotice = notice
		s.goalMu.Unlock()
		return
	}
	s.emit(core.Event{Type: core.EventGoal, Content: notice})
}

// flushGoalNotice releases a notice held by handleGoalUpdated (or by the
// resume check) once it is safe to show it.
func (s *appServerSession) flushGoalNotice(userTurn bool) {
	s.goalMu.Lock()
	resumeNotice := ""
	if userTurn && s.resumeGoal != "" {
		resumeNotice = fmt.Sprintf("上次的 goal 已在重启时清除（%s）。需要的话重新发 /goal。", s.resumeGoal)
		s.resumeGoal = ""
	}
	notice := s.goalNotice
	s.goalNotice = ""
	s.goalMu.Unlock()
	if resumeNotice != "" {
		s.emit(core.Event{Type: core.EventGoal, Content: resumeNotice})
	}
	if notice != "" {
		s.emit(core.Event{Type: core.EventGoal, Content: notice})
	}
}

// syncGoalAfterResume refuses to leave an unattended goal running: if
// cc-connect restarted while codex still had an active goal, resuming the
// thread would spend quota with nobody watching. The goal is cleared and the
// user is told on the next turn.
func (s *appServerSession) syncGoalAfterResume() error {
	threadID := s.CurrentSessionID()
	if threadID == "" {
		return fmt.Errorf("goal resume: empty thread id")
	}
	var resp threadGoalGetResponse
	if err := s.request("thread/goal/get", map[string]any{"threadId": threadID}, &resp); err != nil {
		return fmt.Errorf("codex app-server goal/get after resume: %w", err)
	}
	if resp.Goal == nil {
		s.storeGoal(threadGoal{})
		return nil
	}
	if !strings.EqualFold(resp.Goal.Status, "active") {
		s.storeGoal(*resp.Goal)
		return nil
	}
	objective := resp.Goal.Objective
	s.storeGoal(*resp.Goal)
	if err := s.ClearGoal(); err != nil {
		return fmt.Errorf("codex app-server goal/clear after resume: %w", err)
	}
	s.goalMu.Lock()
	s.resumeGoal = objective
	s.goalMu.Unlock()
	slog.Info("codex app-server goal cleared after resume", "thread_id", threadID)
	return nil
}

func (s *appServerSession) flushPendingAsThinking() {
	s.stateMu.Lock()
	msgs := append([]string(nil), s.pendingMsgs...)
	s.pendingMsgs = s.pendingMsgs[:0]
	s.stateMu.Unlock()

	for _, text := range msgs {
		if strings.TrimSpace(text) != "" {
			s.emit(core.Event{Type: core.EventThinking, Content: text})
		}
	}
}

func (s *appServerSession) flushPendingAsText() {
	s.stateMu.Lock()
	msgs := append([]string(nil), s.pendingMsgs...)
	s.pendingMsgs = s.pendingMsgs[:0]
	s.stateMu.Unlock()

	for _, text := range msgs {
		if strings.TrimSpace(text) != "" {
			s.emit(core.Event{Type: core.EventText, Content: text})
		}
	}
}

// Keep the RPC reader available even when the platform is slow. Progress
// can be lossy; replies and terminal events must not overtake one another.
func (s *appServerSession) emit(event core.Event) {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.deliveryClosed || s.deliverySealed || s.quarantined || s.events == nil {
		return
	}
	event.DeferredTarget = s.batchTarget
	if event.Done {
		s.batchTarget = nil
	}
	if s.paused {
		s.overflow = append(s.overflow, event)
		return
	}
	if s.deliveryDone == nil {
		select {
		case s.events <- event:
			return
		default:
		}
	}
	switch event.Type {
	case core.EventThinking, core.EventToolUse, core.EventToolResult:
		slog.Debug("codex appserver: dropping progress under backpressure", "type", event.Type)
		return
	}
	s.overflow = append(s.overflow, event)
	s.startOverflowLocked()
}

func (s *appServerSession) startOverflowLocked() {
	if s.deliveryDone == nil && !s.deliveryClosed && !s.paused && len(s.overflow) > 0 {
		s.deliveryStop = make(chan struct{})
		s.deliveryDone = make(chan struct{})
		go s.drainOverflow(s.deliveryStop, s.deliveryDone)
	}
}

// An aborted transport must not discard the preceding turn's terminal
// event. Only explicit Close (consumer detached) interrupts delivery.
func (s *appServerSession) drainOverflow(stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	for {
		s.eventMu.Lock()
		if len(s.overflow) == 0 || s.deliveryClosed {
			s.overflow = nil
			s.deliveryDone = nil
			s.closeSealedEventsLocked()
			s.eventMu.Unlock()
			s.signalDeferredMessages()
			return
		}
		event := s.overflow[0]
		s.overflow[0] = core.Event{}
		s.overflow = s.overflow[1:]
		s.eventMu.Unlock()
		select {
		case s.events <- event:
		case <-stop:
			return
		}
	}
}

// DrainBufferedEvents is called by the sole consumer during resync.
// A worker may hold a terminal event between removing it from overflow
// and sending it to events. Keep receiving until both are quiescent.
func (s *appServerSession) DrainBufferedEvents() []core.Event {
	var events []core.Event
	for {
		s.eventMu.Lock()
		done := s.deliveryDone
		select {
		case e, ok := <-s.events:
			s.eventMu.Unlock()
			if !ok {
				return events
			}
			events = append(events, e)
			continue
		default:
			s.eventMu.Unlock()
		}
		if done == nil {
			return events
		}
		select {
		case e, ok := <-s.events:
			if !ok {
				return events
			}
			events = append(events, e)
		case <-done:
		}
	}
}

func (s *appServerSession) emitError(err error) {
	if err == nil {
		return
	}
	s.emit(core.Event{Type: core.EventError, Error: err})
}

func (s *appServerSession) request(method string, params any, out any) error {
	return s.requestWithTimeout(method, params, out, appServerRequestTimeout)
}

func (s *appServerSession) startPendingLocked() bool {
	for _, req := range s.pending {
		if req.native {
			return true
		}
	}
	return false
}

func (s *appServerSession) startPending() bool {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	return s.startPendingLocked()
}

func (s *appServerSession) requestWithTimeout(method string, params any, out any, timeout time.Duration) error {
	return s.requestInput(method, params, out, timeout, nil)
}
func (s *appServerSession) requestInput(method string, params any, out any, timeout time.Duration, t *nativeStart) error {
	id := s.nextID.Add(1)
	ch := make(chan rpcResponseEnvelope, 1)

	s.pendingMu.Lock()
	start, goal := method == "turn/start", method == "thread/goal/set"
	if s.sealed || s.transportEnded || (s.ctx != nil && s.ctx.Err() != nil) {
		s.pendingMu.Unlock()
		if err := s.TransportError(); err != nil {
			return err
		}
		return context.Canceled
	}
	running := s.GoalTurnRunning()
	if (start || goal) && (s.ticket != t || t != nil && (t.settled || t.writing)) || (start && running) || ((start || goal) && s.startPendingLocked()) {
		s.pendingMu.Unlock()
		return errTurnBusy
	}
	if s.pending == nil {
		s.pending = make(map[int64]pendingRPC)
	}
	deadline := time.Now().Add(timeout)
	native := start || (goal && !running)
	var resumeID string
	if method == "thread/resume" {
		if m, ok := params.(map[string]any); ok {
			resumeID, _ = m["threadId"].(string)
		}
	}
	if t != nil && goal {
		t.goal, _ = params.(map[string]any)["objective"].(string)
	}
	s.pending[id] = pendingRPC{ticket: t, method: method, resumeID: resumeID, ch: ch, start: start, goal: goal, native: native, deadline: deadline}
	s.pendingMu.Unlock()

	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}

	var resp rpcResponseEnvelope
	writeErr := s.writeInputWithTimeout(method, payload, time.Until(deadline), t)
	if t != nil && errors.Is(writeErr, errTurnBusy) {
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
		return errTurnBusy
	}
	err := writeErr
	if err == nil {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case resp = <-ch:
		case <-s.contextDone():
			err = s.contextErr()
		case <-timer.C:
			err = fmt.Errorf("%s timed out", method)
		}
	}
	if err != nil {
		// A response already buffered for this ID wins even if Write blocked.
		s.endTransport(err, id, native || writeErr != nil || (s.ctx != nil && s.ctx.Err() != nil))
		resp = <-ch
	}
	if resp.Error != nil {
		resp.failure = errors.New(strings.TrimSpace(resp.Error.Message))
	} else if resp.failure != nil && method == "turn/steer" {
		resp.failure = uncertainDelivery{resp.failure}
	}
	if resp.failure == nil && out != nil {
		if err := json.Unmarshal(resp.Result, out); err != nil {
			resp.failure = fmt.Errorf("decode %s response: %w", method, err)
		}
	}
	if resp.failure != nil {
		if resp.completed {
			resp.failure = completedTurnError{resp.failure}
		} else if resp.accepted {
			resp.failure = acceptedTurnError{resp.failure}
		}
		return settledRPCError{error: resp.failure, canceled: resp.canceled}
	}
	return resp.failure
}

func (s *appServerSession) writeJSONWithTimeout(method string, v any, timeout time.Duration) error {
	return s.writeInputWithTimeout(method, v, timeout, nil)
}
func (s *appServerSession) writeInputWithTimeout(method string, v any, timeout time.Duration, t *nativeStart) error {
	done := make(chan error, 1)
	go func() {
		done <- s.writeInput(v, t)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	ctxDone := s.contextDone()
	select {
	case err := <-done:
		return err
	case <-ctxDone:
		return s.contextErr()
	case <-timer.C:
		// The response may already be buffered even if Write has
		// not returned. The caller arbitrates before aborting transport.
		return fmt.Errorf("%s write timed out", method)
	}
}

func (s *appServerSession) contextDone() <-chan struct{} {
	if s.ctx == nil {
		return nil
	}
	return s.ctx.Done()
}

func (s *appServerSession) contextErr() error {
	if s.ctx == nil {
		return context.Canceled
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

func (s *appServerSession) abortTransport() {
	s.alive.Store(false)
	if s.cancel != nil {
		s.cancel()
	}

	s.procMu.Lock()
	if s.stdin != nil {
		_ = s.stdin.Close()
		s.stdin = nil
	}
	if s.stdout != nil {
		_ = s.stdout.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
	}
	s.procMu.Unlock()
}

func (s *appServerSession) notify(method string, params any) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		payload["params"] = params
	}
	return s.writeJSON(payload)
}

func (s *appServerSession) writeJSON(v any) error {
	return s.writeInput(v, nil)
}
func (s *appServerSession) writeInput(v any, t *nativeStart) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("codex app-server encode: %w", err)
	}

	s.procMu.Lock()
	stdin := s.stdin
	s.procMu.Unlock()
	if stdin == nil {
		return fmt.Errorf("codex app-server connection is closed")
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if t != nil {
		s.pendingMu.Lock()
		ok := s.ticket == t && !t.settled && !s.sealed && !s.transportEnded && (s.ctx == nil || s.ctx.Err() == nil)
		if ok {
			t.writing = true
		}
		s.pendingMu.Unlock()
		if !ok {
			return errTurnBusy
		}
	}
	if _, err := stdin.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("codex app-server write: %w", err)
	}
	return nil
}
