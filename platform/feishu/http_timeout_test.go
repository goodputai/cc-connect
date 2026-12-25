package feishu

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

// Exercise the production constructors, not a test client with its own timeout.
// The outer deadline only bounds the negative control on the old implementation.
func TestFeishuHTTPTimeout(t *testing.T) {
	for _, mode := range []string{"headers", "body", "replay", "token", "caller"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var auth, writes atomic.Int32
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				switch {
				case strings.HasSuffix(r.URL.Path, "/tenant_access_token/internal"):
					auth.Add(1)
					if mode != "token" {
						io.WriteString(w, `{"code":0,"expire":7200,"tenant_access_token":"test-token"}`)
						return
					}
				case strings.HasSuffix(r.URL.Path, "/reply"):
					if writes.Add(1) <= 2 && mode == "replay" {
						// SDK retries once before the platform's fresh-token replay.
						io.WriteString(w, `{"code":99991663,"msg":"Invalid access token"}`)
						return
					}
					if mode == "body" {
						io.WriteString(w, `{"code":`)
						w.(http.Flusher).Flush()
					}
				default:
					t.Errorf("unexpected API path %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer srv.Close()
			defer close(release)

			p, err := newPlatform("feishu", srv.URL, map[string]any{
				"app_id": srv.URL, "app_secret": "test-secret", "enable_feishu_card": false,
			})
			if err != nil {
				t.Fatal(err)
			}
			timeout := 15 * time.Second
			if mode == "caller" {
				timeout = 500 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			start := time.Now()
			// A number in the request URL must not trigger token replay on timeout.
			err = p.Reply(ctx, replyContext{messageID: "om_99991663", chatID: "oc_test"}, "test")
			elapsed := time.Since(start)
			var sdkTimeout *larkcore.ClientTimeoutError
			if !errors.As(err, &sdkTimeout) && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected a request timeout, got %v", err)
			}
			if mode == "caller" {
				if ctx.Err() != context.DeadlineExceeded || elapsed > 3*time.Second {
					t.Fatalf("short caller deadline ignored after %v: %v", elapsed, err)
				}
			} else if ctx.Err() != nil || elapsed < 9*time.Second || elapsed > 14*time.Second {
				t.Fatalf("expected 10s HTTP limit before caller deadline, took %v: %v", elapsed, err)
			}
			wantAuth, wantWrites := int32(1), int32(1)
			switch mode {
			case "token":
				wantWrites = 0
			case "replay":
				wantAuth, wantWrites = 2, 3
			}
			if auth.Load() != wantAuth || writes.Load() != wantWrites {
				t.Fatalf("auth=%d writes=%d, want %d/%d", auth.Load(), writes.Load(), wantAuth, wantWrites)
			}
		})
	}
}
