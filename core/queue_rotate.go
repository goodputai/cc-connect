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
	if err != nil || !utf8.Valid(data) || json.Unmarshal(data, req) != nil ||
		strings.TrimSpace(req.Project) == "" || strings.TrimSpace(req.SessionKey) == "" ||
		strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.Handoff) == "" || len(req.Handoff) > 65536 {
		queueHTTPError(w, 400, errors.New("invalid rotation request or handoff (max 64 KiB)"))
		return false
	}
	return true
}

func (s *APIServer) rotateLocalSession(ctx context.Context, req queueRotateRequest) (RotationOperation, error) {
	e, err := s.rotationEngine(req.Project)
	if err != nil {
		return RotationOperation{}, err
	}
	_, sm := e.sessionContextForKey(req.SessionKey)
	req.ExpectedScope = sm.RotationScope()
	if req.ExpectedSessionID == "" {
		prior, err := sm.Rotation(req.RequestID)
		if err == nil {
			if prior.SessionKey != req.SessionKey || prior.AutoHandoff || prior.Name != req.Name || prior.Handoff != req.Handoff || prior.Lazy != req.Lazy {
				return RotationOperation{}, ErrRotationStale
			}
			return prior, nil
		}
		if !errors.Is(err, ErrRotationNotFound) {
			return RotationOperation{}, err
		}
		active := sm.LookupActive(req.SessionKey)
		if active == nil {
			return RotationOperation{}, ErrRotationNotFound
		}
		req.ExpectedSessionID = active.ID
	}
	if err := ctx.Err(); err != nil {
		return RotationOperation{}, err
	}
	return e.ScheduleRotation(req)
}

func (s *APIServer) handleLocalQueueRotate(w http.ResponseWriter, r *http.Request) {
	var req fleetRotateRequest
	if !decodeQueueRotation(w, r, &req) {
		return
	}
	s.serveLocalRotation(w, r, req.queueRotateRequest)
}

func (s *APIServer) serveLocalRotation(w http.ResponseWriter, r *http.Request, req queueRotateRequest) {
	op, err := s.rotateLocalSession(r.Context(), req)
	if err != nil {
		rotationAPIError(w, err)
		return
	}
	apiJSON(w, rotationHTTPStatus(op), op)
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
			s.serveLocalRotation(w, r, req.queueRotateRequest)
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
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
	})
	c.rotateTarget = func(ctx context.Context, target queueSource, id, handoff string) (RotationOperation, int, error) {
		req := queueRotateRequest{Project: target.Project, SessionKey: target.SessionKey, RequestID: id, Handoff: handoff}
		var op RotationOperation
		if target.Instance == local {
			// ScheduleRotation owns its worker after registration. Bound the caller's wait as for a remote peer.
			type result struct {
				op  RotationOperation
				err error
			}
			done := make(chan result, 1)
			go func() { op, err := s.rotateLocalSession(ctx, req); done <- result{op, err} }()
			select {
			case <-ctx.Done():
				return op, 503, ctx.Err()
			case res := <-done:
				if res.err != nil {
					return res.op, 0, res.err
				}
				return res.op, rotationHTTPStatus(res.op), nil
			}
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
			return op, resp.StatusCode, fmt.Errorf("rotate HTTP %d", resp.StatusCode)
		}
		err = json.NewDecoder(io.LimitReader(resp.Body, queueBodyLimit)).Decode(&op)
		return op, resp.StatusCode, err
	}
}
