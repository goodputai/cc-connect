package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

type queueRotateRequest = RotateRequest

type fleetRotateRequest struct {
	Instance string `json:"instance"`
	queueRotateRequest
}

func decodeQueueRotation(w http.ResponseWriter, r *http.Request, req *fleetRotateRequest) bool {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(50 * time.Second))
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, queueBodyLimit))
	if err != nil || !utf8.Valid(data) {
		queueHTTPError(w, 400, errors.New("invalid rotation request or handoff (max 64 KiB)"))
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var extra any
	if dec.Decode(req) != nil || dec.Decode(&extra) != io.EOF ||
		strings.TrimSpace(req.Project) == "" || strings.TrimSpace(req.SessionKey) == "" ||
		strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.Handoff) == "" || len(req.Handoff) > 65536 {
		queueHTTPError(w, 400, errors.New("invalid rotation request or handoff (max 64 KiB)"))
		return false
	}
	return true
}

func sameQueueRotation(prior RotationOperation, req queueRotateRequest) bool {
	return prior.SessionKey == req.SessionKey && !prior.AutoHandoff &&
		prior.Name == req.Name && prior.Handoff == req.Handoff && prior.Lazy == req.Lazy
}

func (s *APIServer) rotateLocalSession(ctx context.Context, req queueRotateRequest) (RotationOperation, error) {
	e, err := s.rotationEngine(req.Project)
	if err != nil {
		return RotationOperation{}, err
	}
	_, sm := e.sessionContextForKey(req.SessionKey)
	omittedExpected := req.ExpectedSessionID == ""
	scope, prior, hasPrior, activeID := sm.ResolveRotationTarget(req.SessionKey, req.RequestID)
	if req.ExpectedScope != "" && req.ExpectedScope != scope {
		return RotationOperation{}, ErrRotationStale
	}
	if req.ExpectedScope == "" {
		req.ExpectedScope = scope
	}
	if omittedExpected {
		if hasPrior {
			if !sameQueueRotation(prior, req) {
				return RotationOperation{}, ErrRotationStale
			}
			return prior, nil
		}
		if activeID == "" {
			return RotationOperation{}, ErrRotationNotFound
		}
		req.ExpectedSessionID = activeID
	}
	if err := ctx.Err(); err != nil {
		return RotationOperation{}, err
	}
	op, err := e.ScheduleRotation(req)
	if omittedExpected && errors.Is(err, ErrRotationStale) {
		if prior, lookupErr := sm.Rotation(req.RequestID); lookupErr == nil && sameQueueRotation(prior, req) {
			return prior, nil
		}
	}
	return op, err
}

func (s *APIServer) handleLocalQueueRotate(w http.ResponseWriter, r *http.Request) {
	var req fleetRotateRequest
	if !decodeQueueRotation(w, r, &req) {
		return
	}
	s.serveLocalRotation(w, r, req.queueRotateRequest)
}

func (s *APIServer) rotateLocalBounded(ctx context.Context, req queueRotateRequest) (RotationOperation, int, error) {
	if err := ctx.Err(); err != nil {
		return RotationOperation{}, http.StatusServiceUnavailable, err
	}
	// ScheduleRotation owns its worker after registration. Bound the caller's wait as for a remote peer.
	type result struct {
		op  RotationOperation
		err error
	}
	done := make(chan result, 1)
	go func() {
		op, err := s.rotateLocalSession(ctx, req)
		done <- result{op, err}
	}()
	select {
	case <-ctx.Done():
		return RotationOperation{}, http.StatusServiceUnavailable, ctx.Err()
	case res := <-done:
		if res.err != nil {
			if errors.Is(res.err, context.DeadlineExceeded) || errors.Is(res.err, context.Canceled) {
				return RotationOperation{}, http.StatusServiceUnavailable, res.err
			}
			return res.op, 0, res.err
		}
		return res.op, rotationHTTPStatus(res.op), nil
	}
}

func (s *APIServer) serveLocalRotation(w http.ResponseWriter, r *http.Request, req queueRotateRequest) {
	op, status, err := s.rotateLocalBounded(r.Context(), req)
	if err != nil {
		if status == http.StatusServiceUnavailable {
			queueHTTPError(w, status, err)
			return
		}
		rotationAPIError(w, err)
		return
	}
	apiJSON(w, status, op)
}

func rotationHTTPStatus(op RotationOperation) int {
	if op.Status == "SCHEDULED" {
		return http.StatusAccepted
	}
	return http.StatusOK
}

func (p *queueRemote) postJSONLong(ctx context.Context, path string, value any) (*http.Response, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Transport: p.client.Transport, CheckRedirect: p.client.CheckRedirect}
	return client.Do(req)
}

func (s *APIServer) registerFleetRotate(mux *http.ServeMux, c *queueCenter, local string, remotes map[string]*queueRemote) {
	mux.HandleFunc("POST /v1/fleet/rotate", func(w http.ResponseWriter, r *http.Request) {
		var req fleetRotateRequest
		if !decodeQueueRotation(w, r, &req) {
			return
		}
		if strings.TrimSpace(req.Instance) == "" {
			queueHTTPError(w, 400, errors.New("instance required"))
			return
		}
		if req.Instance == local {
			ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
			defer cancel()
			s.serveLocalRotation(w, r.WithContext(ctx), req.queueRotateRequest)
			return
		}
		peer := remotes[req.Instance]
		if peer == nil {
			queueHTTPError(w, 404, errors.New("instance not found"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
		defer cancel()
		resp, err := peer.postJSONLong(ctx, "/x/sessions/rotate", req.queueRotateRequest)
		if err != nil {
			queueHTTPError(w, 503, err)
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, queueBodyLimit))
		if err != nil {
			queueHTTPError(w, 503, err)
			return
		}
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
	})
	c.rotateTarget = func(ctx context.Context, target queueSource, id, handoff string) (RotationOperation, int, error) {
		req := queueRotateRequest{Project: target.Project, SessionKey: target.SessionKey, RequestID: id, Handoff: handoff}
		var op RotationOperation
		if target.Instance == local {
			return s.rotateLocalBounded(ctx, req)
		}
		peer := remotes[target.Instance]
		if peer == nil {
			return op, 404, errors.New("instance not found")
		}
		resp, err := peer.postJSONLong(ctx, "/x/sessions/rotate", req)
		if err != nil {
			return op, 503, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 && resp.StatusCode != 202 {
			msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, queueBodyLimit))
			if text := strings.TrimSpace(string(msg)); text != "" {
				return op, resp.StatusCode, fmt.Errorf("rotate HTTP %d: %s", resp.StatusCode, text)
			}
			return op, resp.StatusCode, fmt.Errorf("rotate HTTP %d", resp.StatusCode)
		}
		err = json.NewDecoder(io.LimitReader(resp.Body, queueBodyLimit)).Decode(&op)
		return op, resp.StatusCode, err
	}
}
