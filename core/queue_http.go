package core

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	queuePollInterval          = 2 * time.Second
	queueHTTPDialTimeout       = 5 * time.Second
	queueHTTPReadHeaderTimeout = 10 * time.Second
	queueHTTPTimeout           = 15 * time.Second
	queueHTTPReadTimeout       = 20 * time.Second
	queueHTTPWriteTimeout      = 30 * time.Second
	queueBodyLimit             = 1 << 20
)

// QueuePeerConfig identifies an executor as seen by the center.
type QueuePeerConfig struct {
	Name, URL string
}

type QueueCenterConfig struct {
	Address, Instance                                 string
	Peers                                             []QueuePeerConfig
	CronRetryBackoff, CronRetryWindow                 string
	StallAfter, StopAfter                             string
	IdleSilenceThreshold, HardTurnTimeout             string
	StallNotifySession                                string
	DisableRestartResume                              bool
	DisableAppend, DisableQueueBrief, DisableTakeover bool
	AllowedRepoRoots                                  []string
}

type QueueExecutorConfig struct {
	Address, Instance string
	CenterURL         string
	StallAfter        string
}

type queueSession struct {
	ContextTokens int        `json:"context_tokens,omitempty"`
	CompactCount  int        `json:"compact_count,omitempty"`
	Instance      string     `json:"instance"`
	Project       string     `json:"project"`
	SessionKey    string     `json:"session_key"`
	ChatName      string     `json:"chat_name"`
	State         string     `json:"state"`
	TurnStartedAt *time.Time `json:"turn_started_at"`
	TurnSource    string     `json:"turn_source"`
	QueueDepth    int        `json:"queue_depth"`
	Halted        bool       `json:"halted"`
	Attempt       string     `json:"attempt,omitempty"`
	StopStarted   bool       `json:"stop_started,omitempty"`
	Finished      bool       `json:"finished,omitempty"`
	ItemID        string     `json:"item_id,omitempty"`
	LastEventAt   *time.Time `json:"last_event_at,omitempty"`
	TurnID        string     `json:"turn_id,omitempty"`
}

type queueFleetNode struct {
	Instance         string         `json:"instance"`
	Reachable        bool           `json:"reachable"`
	FetchedAt        *time.Time     `json:"fetched_at"`
	Sessions         []queueSession `json:"sessions"`
	processStartedAt time.Time
	unreachableSince *time.Time
	requestedAt      time.Time
	probeRejected    bool
}

type queueRemote struct {
	name, url string
	client    *http.Client
}

func newQueueDialer() *net.Dialer {
	return &net.Dialer{Timeout: queueHTTPDialTimeout, KeepAlive: 30 * time.Second}
}

func wrapQueueDialContext(base func(context.Context, string, string) (net.Conn, error), timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return base(dialCtx, network, addr)
	}
}

func newQueueRemote(cfg QueuePeerConfig) (*queueRemote, error) {
	target, err := url.Parse(cfg.URL)
	if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") ||
		target.User != nil || target.RawQuery != "" || target.Fragment != "" ||
		(target.Path != "" && target.Path != "/") {
		return nil, errors.New("queue peer URL must be an HTTP(S) origin")
	}
	// Queue peers talk directly over the private network.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := newQueueDialer()
	transport.DialContext = wrapQueueDialContext(dialer.DialContext, dialer.Timeout)
	client := &http.Client{Transport: transport, Timeout: queueHTTPTimeout, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &queueRemote{cfg.Name, strings.TrimRight(target.String(), "/"), client}, nil
}

type queueSessionHTTPError int

func (e queueSessionHTTPError) Error() string {
	return fmt.Sprintf("executor session lookup returned HTTP %d", int(e))
}

func (p *queueRemote) fetchSessions(ctx context.Context) ([]queueSession, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"/x/sessions", nil)
	if err != nil {
		return nil, time.Time{}, err
	}
	res, err := p.client.Do(req)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, time.Time{}, queueSessionHTTPError(res.StatusCode)
	}
	var sessions []queueSession
	if err := json.NewDecoder(res.Body).Decode(&sessions); err != nil {
		return nil, time.Time{}, fmt.Errorf("decode executor sessions: %w", err)
	}
	for i := range sessions {
		sessions[i].Instance = p.name
	}
	boot, _ := time.Parse(time.RFC3339Nano, res.Header.Get(queueProcessStartedHeader))
	return sessions, boot, nil
}

var queuePrivateNetworks = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("100.64.0.0/10"),
}

func validateQueueListenAddress(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid queue listener address %q: %w", address, err)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("queue listener requires a literal loopback or private IP: %q", host)
	}
	ip = ip.Unmap()
	if ip.IsLoopback() {
		return nil
	}
	for _, network := range queuePrivateNetworks {
		if network.Contains(ip) {
			return nil
		}
	}
	return fmt.Errorf("queue listener IP %q is outside the permitted networks", host)
}

type queueHTTPTimeouts struct {
	readHeader time.Duration
	read       time.Duration
	write      time.Duration
	idle       time.Duration
}

var defaultQueueHTTPTimeouts = queueHTTPTimeouts{
	readHeader: queueHTTPReadHeaderTimeout,
	read:       queueHTTPReadTimeout,
	write:      queueHTTPWriteTimeout,
	idle:       time.Minute,
}

func (s *APIServer) startQueueHTTP(address string, handler http.Handler, setup func(context.Context)) (context.Context, error) {
	ctx, _, err := s.startQueueHTTPWithTimeouts(address, handler, setup, defaultQueueHTTPTimeouts)
	return ctx, err
}

func (s *APIServer) startQueueHTTPWithTimeouts(address string, handler http.Handler, setup func(context.Context), timeouts queueHTTPTimeouts) (context.Context, string, error) {
	if err := validateQueueListenAddress(address); err != nil {
		return nil, "", err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, "", fmt.Errorf("listen on queue address: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			handler.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: timeouts.readHeader,
		ReadTimeout:       timeouts.read,
		WriteTimeout:      timeouts.write,
		IdleTimeout:       timeouts.idle,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	s.queueHTTP, s.queueCancel = server, cancel
	if setup != nil {
		setup(ctx)
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("queue HTTP server failed", "error", err)
		}
	}()
	addr := listener.Addr().String()
	slog.Info("queue HTTP server started", "address", addr)
	return ctx, addr, nil
}

type queueFleet struct {
	peers []*queueRemote
	kick  chan struct{}
	mu    sync.RWMutex
	nodes map[string]queueFleetNode
}

func (node queueFleetNode) view() queueView {
	return queueView{Known: true, Reachable: node.Reachable, FetchedAt: node.FetchedAt, Sessions: node.Sessions,
		UnreachableSince: node.unreachableSince, ProcessStartedAt: node.processStartedAt, probeRejected: node.probeRejected}
}

func (f *queueFleet) probeCron(ctx context.Context, targets []queueSource) map[string]queueView {
	wanted := make(map[string]bool, len(targets))
	for _, target := range targets {
		wanted[target.Instance] = true
	}
	var peers []*queueRemote
	for _, peer := range f.peers {
		if wanted[peer.name] {
			peers = append(peers, peer)
		}
	}
	views := make(map[string]queueView, len(peers))
	for _, node := range f.refresh(ctx, peers) {
		views[node.Instance] = node.view()
	}
	return views
}

// Refresh only the requested peers, once per instance. The retry uses these
// responses directly. Normal dispatch also needs to see the recovered peers.
func (f *queueFleet) refresh(ctx context.Context, peers []*queueRemote) []queueFleetNode {
	next := make([]queueFleetNode, len(peers))
	interrupted := make([]bool, len(peers))
	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Go(func() {
			// fetched_at is when the request was sent, so a snapshot is never
			// newer than the executor state it describes.
			sent := time.Now()
			sessions, boot, err := peer.fetchSessions(ctx)
			if err != nil {
				// Attribute the deadline to this request, not a slower sibling.
				// A normal client timeout with a live caller is an offline signal.
				interrupted[i] = errors.Is(err, context.Canceled) ||
					(ctx.Err() == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded))
				failedAt := time.Now()
				var status queueSessionHTTPError
				rejected := errors.As(err, &status) && status < 500 && status != http.StatusRequestTimeout
				next[i] = queueFleetNode{Instance: peer.name, Sessions: []queueSession{}, requestedAt: sent, unreachableSince: &failedAt, probeRejected: rejected}
				return
			}
			next[i] = queueFleetNode{Instance: peer.name, Reachable: true, requestedAt: sent, FetchedAt: &sent, Sessions: sessions, processStartedAt: boot}
		})
	}
	wg.Wait()
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, node := range next {
		previous := f.nodes[node.Instance]
		// A periodic poll started before a fresh probe can finish after it.
		if node.requestedAt.Before(previous.requestedAt) {
			previous.Sessions = append([]queueSession(nil), previous.Sessions...)
			next[i] = previous
			continue
		}
		// Explicit cancellation invalidates the batch. A deadline only
		// invalidates requests actually cut short by that deadline.
		if ctx.Err() == context.Canceled || interrupted[i] {
			continue
		}
		if !node.Reachable {
			node.FetchedAt = previous.FetchedAt
			if previous.unreachableSince != nil {
				node.unreachableSince = previous.unreachableSince
			}
		}
		f.nodes[node.Instance] = node
	}
	return next
}

func (f *queueFleet) run(ctx context.Context, onPoll func()) {
	// A sibling can take the entire freshness window. Publish and signal
	// independently, coalescing ticks and kicks behind each in-flight poll.
	var wg sync.WaitGroup
	defer wg.Wait()
	wake := make([]chan struct{}, len(f.peers))
	for i, peer := range f.peers {
		poll := make(chan struct{}, 1)
		wake[i] = poll
		wg.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case <-poll:
					f.refresh(ctx, []*queueRemote{peer})
					if ctx.Err() == nil {
						onPoll()
					}
				}
			}
		})
	}
	ticker := time.NewTicker(queuePollInterval)
	defer ticker.Stop()
	for {
		if len(wake) == 0 {
			onPoll()
		}
		for _, poll := range wake {
			select {
			case poll <- struct{}{}:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-f.kick:
		}
	}
}

func (f *queueFleet) snapshot() []queueFleetNode {
	f.mu.RLock()
	defer f.mu.RUnlock()
	nodes := make([]queueFleetNode, 0, len(f.peers)+1)
	for _, peer := range f.peers {
		node, ok := f.nodes[peer.name]
		if !ok {
			node = queueFleetNode{Instance: peer.name, Sessions: []queueSession{}}
		} else {
			node.Sessions = append([]queueSession(nil), node.Sessions...)
		}
		nodes = append(nodes, node)
	}
	return nodes
}

func (s *APIServer) setQueueStallThreshold(stallAfter time.Duration) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, engine := range s.engines {
		engine.queueStallAfter.Store(int64(stallAfter))
	}
}

func (e *Engine) queueStallThreshold() time.Duration {
	if threshold := time.Duration(e.queueStallAfter.Load()); threshold > 0 {
		return threshold
	}
	return queueDefaultStallAfter
}

func (s *APIServer) StartQueueCenter(cfg QueueCenterConfig, dataDir string) error {
	if cfg.Instance == "" {
		return errors.New("queue center instance is required")
	}
	fleet := &queueFleet{nodes: make(map[string]queueFleetNode), kick: make(chan struct{}, 1)}
	seen := map[string]bool{cfg.Instance: true}
	for _, peer := range cfg.Peers {
		if peer.Name == "" || seen[peer.Name] {
			return errors.New("queue executor names must be nonempty and unique")
		}
		remote, err := newQueueRemote(peer)
		if err != nil {
			return fmt.Errorf("queue executor %q: %w", peer.Name, err)
		}
		seen[peer.Name] = true
		fleet.peers = append(fleet.peers, remote)
	}
	stallAfter, stopAfter, err := queueStallThresholds(cfg.StallAfter, cfg.StopAfter)
	if err != nil {
		return err
	}
	retry, err := parseCronRetry(cfg.CronRetryBackoff, cfg.CronRetryWindow)
	if err != nil {
		return err
	}
	// Validate before opening the store, which can migrate legacy files.
	idleSilence, hardTurnTimeout := queueIdleSilence, queueHardTurnTimeout
	if cfg.IdleSilenceThreshold != "" {
		idleSilence, err = time.ParseDuration(cfg.IdleSilenceThreshold)
		if err != nil || idleSilence <= 0 {
			return errors.New("queue_center.idle_silence_threshold must be a positive duration")
		}
	}
	if cfg.HardTurnTimeout != "" {
		hardTurnTimeout, err = time.ParseDuration(cfg.HardTurnTimeout)
		if err != nil || hardTurnTimeout < queueTurnTimeout {
			return fmt.Errorf("queue_center.hard_turn_timeout must be at least %s", queueTurnTimeout)
		}
	}
	center, err := newQueueCenter(filepath.Join(dataDir, "queue"))
	if err != nil {
		return err
	}
	center.idleSilence, center.hardTurnTimeout = idleSilence, hardTurnTimeout
	center.cronRetry, center.probeCron = retry, fleet.probeCron
	center.stallAfter, center.stopAfter = stallAfter, stopAfter
	center.stallNotifyInstance, center.stallNotifySession = cfg.Instance, cfg.StallNotifySession
	center.resumeAfterRestart = !cfg.DisableRestartResume
	center.disableAppend, center.disableQueueBrief, center.disableTakeover = cfg.DisableAppend, cfg.DisableQueueBrief, cfg.DisableTakeover
	center.allowedRepoRoots = append([]string(nil), cfg.AllowedRepoRoots...)
	remotes := make(map[string]*queueRemote, len(fleet.peers))
	for _, peer := range fleet.peers {
		remotes[peer.name] = peer
	}
	center.probeInboundTarget = func(target *queueSource) (bool, error) {
		peer := remotes[target.Instance]
		if peer == nil {
			return false, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), queueHTTPTimeout)
		defer cancel()
		sessions, _, err := peer.fetchSessions(ctx)
		if err != nil {
			return false, err
		}
		_, found := (queueView{Sessions: sessions}).session(target.Project, target.SessionKey)
		return found, nil
	}
	center.views = func() map[string]queueView {
		now := time.Now()
		views := map[string]queueView{cfg.Instance: {Known: true, Reachable: true, FetchedAt: &now, Sessions: s.queueSessions(cfg.Instance), ProcessStartedAt: processStartedAt}}
		for _, node := range fleet.snapshot() {
			views[node.Instance] = node.view()
		}
		return views
	}
	center.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
		if instance == cfg.Instance {
			return s.queueTurns.accept(req)
		}
		remote := remotes[instance]
		if remote == nil {
			return queueTurnReport{}, http.StatusNotFound, errors.New("instance not found")
		}
		return remote.startTurn(ctx, req)
	}
	center.stopTurn = func(ctx context.Context, instance string, req queueStopRequest) error {
		if instance == cfg.Instance {
			_, err := s.queueTurns.stop(ctx, req)
			return err
		}
		remote := remotes[instance]
		if remote == nil {
			return errors.New("instance not found")
		}
		return remote.stopTurn(ctx, req)
	}
	center.stopSession = func(ctx context.Context, instance string, req queueSessionStopRequest) error {
		if instance == cfg.Instance {
			_, err := s.queueTurns.stopSession(ctx, req)
			return err
		}
		remote := remotes[instance]
		if remote == nil {
			return errors.New("instance not found")
		}
		err := remote.stopSession(ctx, req)
		if req.Preempt {
			// The stop can change the executor's state even if its response was
			// lost. Ask the existing poller for a fresh view.
			select {
			case fleet.kick <- struct{}{}:
			default:
			}
		}
		return err
	}
	center.steerTurn = func(ctx context.Context, instance string, req queueSteerTurnRequest) (int, error) {
		if instance == cfg.Instance {
			return s.queueTurns.steer(ctx, req)
		}
		remote := remotes[instance]
		if remote == nil {
			return http.StatusBadGateway, errors.New("instance not found")
		}
		return remote.steerTurn(ctx, req)
	}
	center.notify = s.queueNotify
	center.notifyRestartLimit = func(target queueSource, itemID string) {
		ctx, cancel := context.WithTimeout(context.Background(), queueHTTPTimeout)
		defer cancel()
		var err error
		if target.Instance == cfg.Instance {
			err = s.postRestartLimit(ctx, target.Project, target.SessionKey, itemID)
		} else if peer := remotes[target.Instance]; peer != nil {
			err = peer.postRestartLimit(ctx, target, itemID)
		}
		if err != nil {
			slog.Warn("queue restart limit notice not delivered", "item_id", itemID, "error", err)
		}
	}
	center.notifyFallback = func(target queueSource, text string) error {
		ctx, cancel := context.WithTimeout(context.Background(), queueHTTPTimeout)
		defer cancel()
		if target.Instance == cfg.Instance {
			return s.postSessionNotice(ctx, target.Project, target.SessionKey, text)
		}
		peer := remotes[target.Instance]
		if peer == nil {
			return errors.New("instance not found")
		}
		return peer.postSessionNotice(ctx, target, text)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /x/sessions/rotate", s.handleLocalQueueRotate)
	mux.HandleFunc("GET /v1/fleet", func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		local := queueFleetNode{Instance: cfg.Instance, Reachable: true, FetchedAt: &now, Sessions: s.queueSessions(cfg.Instance)}
		nodes := append([]queueFleetNode{local}, fleet.snapshot()...)
		center.applyDepth(nodes)
		serveQueueFleet(w, r, nodes)
	})
	s.registerFleetRotate(mux, center, cfg.Instance, remotes)
	center.register(mux)
	ctx, err := s.startQueueHTTP(cfg.Address, mux, func(ctx context.Context) {
		// Local sessions use the same executor path as remote ones; their
		// reports go straight to the center.
		s.setQueueStallThreshold(stallAfter)
		s.setCronQueue(&cronQueueDispatch{instance: cfg.Instance, enqueue: func(_ context.Context, req queueEnqueueRequest) (queueEnqueueResponse, int, error) {
			return center.enqueue(req)
		}})
		s.queueTurns = newQueueExecutor(s, ctx, wrapLocalQueueReport(center.report))
	})
	if err != nil {
		return err
	}
	s.queueCenter = center
	s.queueWG.Go(func() { fleet.run(ctx, center.signal) })
	s.queueWG.Go(func() { center.run(ctx) })
	return nil
}

func wrapLocalQueueReport(report func(itemID, event string, body queueTurnReport) (int, error)) queueTurnReporter {
	return func(_ context.Context, itemID, event string, body queueTurnReport) error {
		status, err := report(itemID, event, body)
		if err != nil && isQueueReportGoneStatus(status) {
			return queueReportGone{status}
		}
		return err
	}
}

// queueNotify posts a plain notice into a local session's chat.
func (s *APIServer) queueNotify(sessionKey, text string) {
	s.mu.RLock()
	engines := make([]*Engine, 0, len(s.engines))
	for _, engine := range s.engines {
		engines = append(engines, engine)
	}
	s.mu.RUnlock()
	for _, engine := range engines {
		if engine.sessions.LookupActive(sessionKey) == nil {
			continue
		}
		_, platform, replyCtx, err := engine.resolveOutboundSessionTarget(sessionKey, false)
		if err == nil {
			err = platform.Send(engine.ctx, replyCtx, text)
		}
		if err != nil {
			slog.Warn("queue notice not delivered", "session_key", sessionKey, "error", err)
		}
		return
	}
	slog.Warn("queue notice has no local session", "session_key", sessionKey)
}

func (s *APIServer) StartQueueExecutor(cfg QueueExecutorConfig) error {
	stallAfter, err := parseQueueStallAfter(cfg.StallAfter)
	if err != nil {
		return fmt.Errorf("queue_executor: %w", err)
	}
	center, err := newQueueRemote(QueuePeerConfig{URL: cfg.CenterURL})
	if err != nil {
		return fmt.Errorf("queue center: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /x/sessions/rotate", s.handleLocalQueueRotate)
	mux.HandleFunc("GET /x/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(queueProcessStartedHeader, processStartedAt.Format(time.RFC3339Nano))
		queueJSONMaybeGzip(w, r, s.queueSessions(cfg.Instance))
	})
	mux.HandleFunc("POST /x/sessions/restart-limit", s.handleRestartLimit)
	mux.HandleFunc("POST /x/sessions/notice", s.handleSessionNotice)
	mux.HandleFunc("POST /x/sessions/stop", func(w http.ResponseWriter, r *http.Request) {
		s.queueTurns.serveSessionStop(w, r)
	})
	mux.HandleFunc("POST /x/turns", func(w http.ResponseWriter, r *http.Request) {
		s.queueTurns.serveTurns(w, r)
	})
	mux.HandleFunc("POST /x/turns/{id}/steer", func(w http.ResponseWriter, r *http.Request) {
		var req queueSteerTurnRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		req.ItemID = r.PathValue("id")
		status, err := s.queueTurns.steer(r.Context(), req)
		if err != nil {
			queueHTTPError(w, status, err)
			return
		}
		apiJSON(w, status, map[string]bool{"ok": true})
	})
	mux.HandleFunc("POST /x/turns/{id}/stop", func(w http.ResponseWriter, r *http.Request) {
		var req queueStopRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		req.ItemID = r.PathValue("id")
		status, err := s.queueTurns.stop(r.Context(), req)
		if err != nil {
			queueHTTPError(w, status, err)
			return
		}
		apiJSON(w, status, map[string]bool{"ok": true})
	})
	_, err = s.startQueueHTTP(cfg.Address, mux, func(ctx context.Context) {
		s.setQueueStallThreshold(stallAfter)
		if cfg.Instance != "" {
			s.setCronQueue(&cronQueueDispatch{instance: cfg.Instance, enqueue: center.enqueueCron})
		}
		s.queueTurns = newQueueExecutor(s, ctx, center.reportTurn)
	})
	return err
}

func (s *APIServer) queueSessions(instance string) []queueSession {
	s.mu.RLock()
	engines := make(map[string]*Engine, len(s.engines))
	for name, engine := range s.engines {
		engines[name] = engine
	}
	s.mu.RUnlock()

	result := make([]queueSession, 0)
	for name, engine := range engines {
		for key, row := range engine.queueSessionSnapshot() {
			row.Instance, row.Project, row.SessionKey = instance, name, key
			result = append(result, row)
		}
	}
	if s.queueTurns != nil {
		result = s.queueTurns.applySessions(instance, result)
	}
	for i := range result {
		result[i].Halted, _ = queueGroupHalted(result[i].SessionKey)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Project != result[j].Project {
			return result[i].Project < result[j].Project
		}
		return result[i].SessionKey < result[j].SessionKey
	})
	return result
}

func (e *Engine) queueSessionSnapshot() map[string]queueSession {
	rows := make(map[string]queueSession)
	e.sessions.appendQueueSessions(rows)
	e.interactiveMu.Lock()
	pool := e.workspacePool
	e.interactiveMu.Unlock()
	if pool != nil {
		for _, workspace := range pool.All() {
			workspace.mu.Lock()
			manager := workspace.sessions
			workspace.mu.Unlock()
			if manager != nil {
				manager.appendQueueSessions(rows)
			}
		}
	}
	return rows
}

func (sm *SessionManager) appendQueueSessions(rows map[string]queueSession) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	for key, id := range sm.activeSession {
		session := sm.sessions[id]
		if session == nil {
			continue
		}
		session.mu.Lock()
		if session.Retired {
			session.mu.Unlock()
			continue
		}
		row := queueSession{State: "idle", ContextTokens: session.LastContextTokens, CompactCount: session.CompactCount}
		if session.busy {
			row.State = "starting"
			if !session.queueTurnStart.IsZero() {
				start := session.queueTurnStart
				row.State, row.TurnStartedAt = "busy", &start
				row.TurnSource, row.ItemID = session.queueTurnSource, session.queueItemID
				if !session.queueLastEventAt.IsZero() {
					lastEvent := session.queueLastEventAt
					row.LastEventAt = &lastEvent
				}
			}
		}
		session.mu.Unlock()
		if meta := sm.userMeta[key]; meta != nil {
			row.ChatName = meta.ChatName
		}
		if previous, ok := rows[key]; !ok || previous.State == "idle" {
			rows[key] = row
		}
	}
}

func (p *queueRemote) startTurn(ctx context.Context, req queueTurnRequest) (queueTurnReport, int, error) {
	res, err := p.postJSON(ctx, "/x/turns", req)
	if err != nil {
		return queueTurnReport{}, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return queueTurnReport{}, res.StatusCode, fmt.Errorf("executor returned HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(msg)))
	}
	var report queueTurnReport
	if err := json.NewDecoder(res.Body).Decode(&report); err != nil {
		return queueTurnReport{}, 0, fmt.Errorf("decode executor turn: %w", err)
	}
	return report, res.StatusCode, nil
}

func queueHTTPError(w http.ResponseWriter, status int, err error) {
	if status != http.StatusConflict {
		http.Error(w, err.Error(), status)
		return
	}
	code := queueCodeTurnRunning
	switch {
	case errors.Is(err, errQueueStalled):
		code = queueCodeStalled
	case errors.Is(err, errQueueSessionBusy):
		code = queueCodeSessionBusy
	}
	apiJSON(w, status, map[string]string{"code": code, "error": err.Error()})
}

func (c *queueCenter) register(mux *http.ServeMux) {
	c.registerBoard(mux)
	fail := queueHTTPError
	mux.HandleFunc("POST /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
		var req queueEnqueueRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		res, status, err := c.enqueue(req)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, res)
	})
	mux.HandleFunc("GET /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
		items, err := c.list(r.URL.Query())
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		queueJSONMaybeGzip(w, r, items)
	})
	mux.HandleFunc("GET /v1/queue/bottleneck", func(w http.ResponseWriter, r *http.Request) {
		items, err := c.bottleneck(r.URL.Query())
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		queueJSONMaybeGzip(w, r, items)
	})
	mux.HandleFunc("GET /v1/queue/dag", func(w http.ResponseWriter, r *http.Request) {
		view, err := c.dagSnapshot(r.URL.Query())
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		queueJSONMaybeGzip(w, r, view)
	})
	mux.HandleFunc("GET /v1/queue/trains", func(w http.ResponseWriter, r *http.Request) {
		trains, err := c.trainSnapshots(r.URL.Query())
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		queueJSONMaybeGzip(w, r, trains)
	})
	mux.HandleFunc("POST /v1/queue/dag/precheck", func(w http.ResponseWriter, r *http.Request) {
		var req queueDAGPrecheckRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(queuePrecheckTimeout + 5*time.Second))
		report, status, err := c.dagPrecheck(r.Context(), req)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, report)
	})
	mux.HandleFunc("GET /v1/queue/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		it := c.lookup(r.PathValue("id"))
		if it == nil {
			fail(w, http.StatusNotFound, errors.New("item not found"))
			return
		}
		queueJSONMaybeGzip(w, r, it)
	})
	c.registerAppend(mux)
	mux.HandleFunc("POST /v1/queue/items/{id}/steer", func(w http.ResponseWriter, r *http.Request) {
		var req queueSteerRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		record, status, err := c.steer(r.Context(), r.PathValue("id"), req)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, record)
	})
	mux.HandleFunc("POST /v1/queue/items/{id}/orphan-stop", func(w http.ResponseWriter, r *http.Request) {
		var req queueStopRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		it, status, err := c.orphanStop(r.PathValue("id"), req)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, it)
	})
	mux.HandleFunc("POST /v1/queue/items/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Reason string `json:"reason"`
		}
		if r.ContentLength != 0 && !decodeQueueJSON(w, r, &req) {
			return
		}
		it, status, err := c.cancel(r.PathValue("id"), req.Reason)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, it)
	})
	mux.HandleFunc("PATCH /v1/queue/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		var req queuePatchRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		it, status, err := c.patch(r.PathValue("id"), req)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, it)
	})
	mux.HandleFunc("POST /v1/turns/{id}/{event}", func(w http.ResponseWriter, r *http.Request) {
		var body queueTurnReport
		if !decodeQueueJSON(w, r, &body) {
			return
		}
		status, err := c.report(r.PathValue("id"), r.PathValue("event"), body)
		if err != nil {
			fail(w, status, err)
			return
		}
		apiJSON(w, status, map[string]bool{"ok": true})
	})
}

func queueAcceptsGzip(values []string) bool {
	var explicit, wildcard bool
	for _, value := range values {
		for entry := range strings.SplitSeq(value, ",") {
			coding, _, _ := strings.Cut(entry, ";")
			coding = strings.ToLower(strings.TrimSpace(coding))
			if coding != "gzip" && coding != "*" {
				continue
			}
			_, params, err := mime.ParseMediaType(entry)
			allowed := err == nil
			if q, ok := params["q"]; ok {
				weight, err := strconv.ParseFloat(q, 64)
				allowed = allowed && err == nil && weight > 0 && weight <= 1
			}
			if coding == "gzip" {
				if !allowed {
					return false
				}
				explicit = true
			} else {
				wildcard = wildcard || allowed
			}
		}
	}
	return explicit || wildcard
}

// queueJSONMaybeGzip serves the same JSON representation with negotiated
// compression. HEAD includes the representation headers without encoding a body.
func queueJSONMaybeGzip(w http.ResponseWriter, r *http.Request, v any) {
	w.Header().Add("Vary", "Accept-Encoding")
	compressed := queueAcceptsGzip(r.Header.Values("Accept-Encoding"))
	if compressed {
		w.Header().Set("Content-Encoding", "gzip")
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		return
	}
	if !compressed {
		apiJSON(w, http.StatusOK, v)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	zw := gzip.NewWriter(w)
	if err := json.NewEncoder(zw).Encode(v); err != nil {
		slog.Error("queue: write gzip JSON failed", "error", err)
	}
	if err := zw.Close(); err != nil {
		slog.Error("queue: close gzip writer failed", "error", err)
	}
}

func filterQueueFleet(nodes []queueFleetNode, q url.Values) ([]queueFleetNode, error) {
	instance := q.Get("instance")
	project := q.Get("project")
	sessionKey := q.Get("session_key")
	state := q.Get("state")
	switch state {
	case "", "all":
		state = ""
	case "idle", "starting", "busy":
	default:
		return nil, errors.New("unknown state filter")
	}
	var activeOnly bool
	switch q.Get("active") {
	case "", "false":
	case "true":
		activeOnly = true
	default:
		return nil, errors.New("active must be true or false")
	}
	filtered := make([]queueFleetNode, 0, len(nodes))
	for _, node := range nodes {
		if instance != "" && node.Instance != instance {
			continue
		}
		sessions := make([]queueSession, 0, len(node.Sessions))
		for _, sess := range node.Sessions {
			if project != "" && sess.Project != project {
				continue
			}
			if sessionKey != "" && sess.SessionKey != sessionKey {
				continue
			}
			if state != "" && sess.State != state {
				continue
			}
			if activeOnly && sess.State == "idle" && sess.QueueDepth <= 0 && sess.TurnStartedAt == nil {
				continue
			}
			sessions = append(sessions, sess)
		}
		node.Sessions = sessions
		filtered = append(filtered, node)
	}
	return filtered, nil
}

func serveQueueFleet(w http.ResponseWriter, r *http.Request, nodes []queueFleetNode) {
	filtered, err := filterQueueFleet(nodes, r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	queueJSONMaybeGzip(w, r, filtered)
}
