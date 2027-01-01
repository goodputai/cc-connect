package feishu

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestFeishuMediaRoutes(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		media        bool
	}{
		{"POST", "files", true},
		{"POST", "images", true},
		{"GET", "files/file_1", true},
		{"GET", "images/img_1", true},
		{"GET", "messages/om_1/resources/key?type=file", true},
		{"POST", "messages/om_1/reply", false},
		{"POST", "messages?receive_id_type=chat_id", false},
		{"GET", "messages/om_1?next=/open-apis/im/v1/files/file_1", false},
		{"GET", "messages/om_1/resources/", false},
		{"GET", "files/key/other", false},
		{"GET", "files", false},
	} {
		req := httptest.NewRequest(tc.method, "/proxy/open-apis/im/v1/"+tc.path, nil)
		if got := isFeishuMediaRequest(req); got != tc.media {
			t.Errorf("%s %s media=%t, want %t", tc.method, tc.path, got, tc.media)
		}
	}
}

func TestFeishuMediaTimeout(t *testing.T) {
	client := newFeishuHTTPClient()
	if client.api.Timeout != 10*time.Second || client.media.Timeout != 2*time.Minute {
		t.Fatalf("unexpected limits: API %s, media %s", client.api.Timeout, client.media.Timeout)
	}
	// Scale both limits down. A real SDK download must outlive the short
	// budget, yet a stalled body must still be interrupted by the long one.
	client.api.Timeout = 250 * time.Millisecond
	client.media.Timeout = 2 * time.Second
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/tenant_access_token/internal") {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"code":0,"expire":7200,"tenant_access_token":"test-token"}`)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		delay := 450 * time.Millisecond
		if strings.HasSuffix(r.URL.Path, "/stall") {
			delay = 5 * time.Second
		}
		select {
		case <-r.Context().Done():
		case <-time.After(delay):
			io.WriteString(w, "media")
		}
	}))
	defer srv.Close()
	p := &Platform{client: lark.NewClient("media-"+srv.URL, "test-secret",
		lark.WithOpenBaseUrl(srv.URL+"/proxy"), lark.WithHttpClient(client))}
	data, err := p.downloadResource("om_1", "slow", "file")
	if err != nil || string(data) != "media" {
		t.Fatalf("slow download: data=%q, err=%v", data, err)
	}
	start := time.Now()
	_, err = p.downloadResource("om_1", "stall", "file")
	if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || elapsed < time.Second || elapsed > 4*time.Second {
		t.Fatalf("stalled download: took %v, err=%v", elapsed, err)
	}
}
