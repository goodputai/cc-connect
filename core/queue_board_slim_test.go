package core

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func seedSlimBoardItem(e *qcEnv, item *queueItem) {
	e.c.mu.Lock()
	defer e.c.mu.Unlock()
	item.assign(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
	e.c.prepareLocked(item)
	item.Revision = 1
	e.c.indexItem(item)
	e.c.indexEvent(queueStoreEvent{At: item.CreatedAt, Note: "seeded"}, item)
}

func TestQueueBoardSummaryAndFullViews(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	prompt := "  " + strings.Repeat("测", 121) + "\nbody must remain available in full"
	item := &queueItem{
		Kind: queueKindOrder, Prompt: prompt, Board: "A", Line: "maintenance", Batch: "B1", Owner: "owner",
		DispatchBody: "full dispatch", Tail: "final output", Evidence: []string{"full evidence"},
		DispatchQueue: []queueBrief{{ID: "q_peer"}}, CoalescedCompletions: []queueCompletionRef{{ID: "q_receipt"}},
		Steers: []queueSteerRecord{{queueSteerRequest: queueSteerRequest{Prompt: "full steer"}}},
	}
	seedSlimBoardItem(e, item)
	explicit := &queueItem{Kind: queueKindOrder, Title: "explicit title", Prompt: "different first line"}
	seedSlimBoardItem(e, explicit)
	mux := http.NewServeMux()
	e.c.register(mux)

	for _, path := range []string{"/v1/queue/items", "/v1/queue/bottleneck"} {
		t.Run(path, func(t *testing.T) {
			request := func(query string, want int) *httptest.ResponseRecorder {
				t.Helper()
				resp := httptest.NewRecorder()
				mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, path+query, nil))
				if resp.Code != want {
					t.Fatalf("%s HTTP %d, want %d: %s", query, resp.Code, want, resp.Body)
				}
				return resp
			}
			read := func(query string) []map[string]json.RawMessage {
				t.Helper()
				resp := request(query, http.StatusOK)
				var rows []map[string]json.RawMessage
				if err := json.Unmarshal(resp.Body.Bytes(), &rows); err != nil || len(rows) != 2 {
					t.Fatalf("decode rows = %d, err=%v", len(rows), err)
				}
				if path == "/v1/queue/bottleneck" {
					for i, row := range rows {
						rows[i] = nil
						if err := json.Unmarshal(row["item"], &rows[i]); err != nil {
							t.Fatal(err)
						}
					}
				}
				return rows
			}

			summary := read("?view=summary&include=history")
			title := strings.Repeat("测", 119) + "…"
			want := map[string]string{
				"id": item.ID, "kind": queueKindOrder, "title": title, "state": queueStatusQueued,
				"status": queueStatusQueued, "display_status": queueStatusQueued + "/排队",
				"line": item.Line, "batch": item.Batch, "owner": item.Owner, "board": item.Board,
				"prompt": "", "priority": "P2", "session_key": qcKey,
			}
			for key, expected := range want {
				var got string
				if err := json.Unmarshal(summary[0][key], &got); err != nil || got != expected {
					t.Errorf("summary %q = %q (err=%v), want %q", key, got, err, expected)
				}
			}
			var gotTitle string
			if err := json.Unmarshal(summary[0]["title"], &gotTitle); err != nil ||
				!utf8.ValidString(gotTitle) || utf8.RuneCountInString(gotTitle) != 120 {
				t.Errorf("fallback title is not a valid 120-rune string: %q", gotTitle)
			}
			if got := string(summary[1]["title"]); got != `"explicit title"` {
				t.Errorf("explicit title changed: %s", got)
			}
			for _, key := range []string{"dispatch_body", "dispatch_queue", "coalesced_completions", "steers", "evidence", "tail", "history"} {
				if len(summary[0][key]) != 0 {
					t.Errorf("summary retained %s", key)
				}
			}
			if !bytes.Equal(request("", http.StatusOK).Body.Bytes(), request("?view=full", http.StatusOK).Body.Bytes()) {
				t.Fatal("explicit full and default views differ")
			}
			for _, query := range []string{"", "?view=full", "?include=history", "?view=full&include=history"} {
				full := read(query)[0]
				for _, key := range []string{"prompt", "dispatch_body", "dispatch_queue", "coalesced_completions", "steers", "evidence", "tail"} {
					if len(full[key]) == 0 || bytes.Equal(full[key], []byte(`""`)) {
						t.Errorf("full %s omitted %s", query, key)
					}
				}
				var gotPrompt string
				if err := json.Unmarshal(full["prompt"], &gotPrompt); err != nil || gotPrompt != prompt {
					t.Errorf("full %s changed prompt", query)
				}
				if gotHistory := len(full["history"]) != 0; gotHistory != strings.Contains(query, "include=history") {
					t.Errorf("full %s changed include=history behavior", query)
				}
			}
			for _, invalid := range []struct{ query, message string }{
				{"?view=compact", "unknown view filter"}, {"?kind=anything", "unknown kind filter"},
			} {
				if resp := request(invalid.query, http.StatusBadRequest); strings.TrimSpace(resp.Body.String()) != invalid.message {
					t.Errorf("%s: %s", invalid.query, resp.Body)
				}
			}
		})
	}
}

func TestQueueBoardKindFilterAndPagination(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	mux := http.NewServeMux()
	e.c.register(mux)
	for range 3 {
		for _, kind := range []string{queueKindOrder, queueKindCompletion} {
			seedSlimBoardItem(e, &queueItem{Kind: kind, Prompt: "fixture"})
		}
	}
	for _, tc := range []struct {
		kind string
		seqs []int64
	}{
		{queueKindOrder, []int64{1, 3, 5}}, {queueKindCompletion, []int64{2, 4, 6}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			var seen []int64
			after := int64(0)
			for _, wantCount := range []int{2, 1, 0} {
				resp := httptest.NewRecorder()
				path := fmt.Sprintf("/v1/queue/items?kind=%s&view=summary&after=%d&limit=2", tc.kind, after)
				mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, path, nil))
				var rows []queueItem
				if err := json.Unmarshal(resp.Body.Bytes(), &rows); resp.Code != http.StatusOK || err != nil || len(rows) != wantCount {
					t.Fatalf("%s HTTP %d, got %d rows, want %d: %v", path, resp.Code, len(rows), wantCount, err)
				}
				for _, item := range rows {
					if item.Kind != tc.kind {
						t.Fatalf("kind=%s included %s at seq %d", tc.kind, item.Kind, item.Seq)
					}
					seen = append(seen, item.Seq)
					after = item.Seq
				}
			}
			if !slices.Equal(seen, tc.seqs) {
				t.Fatalf("filtered page order = %v, want %v", seen, tc.seqs)
			}
		})
	}
}

func TestQueueBoardReadRoutesGzipNegotiation(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("gzip-route")
	mux := http.NewServeMux()
	e.c.register(mux)
	for _, path := range []string{
		"/v1/queue/items", "/v1/queue/bottleneck", "/v1/queue/items/" + id, "/v1/queue/items/" + id + "/events",
	} {
		t.Run(path, func(t *testing.T) {
			baseline := httptest.NewRecorder()
			mux.ServeHTTP(baseline, httptest.NewRequest(http.MethodGet, path, nil))
			for _, tc := range []struct {
				name       string
				encodings  []string
				compressed bool
			}{
				{"no encoding", nil, false},
				{"gzip", []string{"gzip"}, true},
				{"gzip zero", []string{"gzip;q=0"}, false},
				{"explicit zero overrides wildcard", []string{"br, *;q=0.8, gzip; q=0.000"}, false},
				{"multiple headers and casing", []string{"br, deflate", " GZIP;Q=0.6 "}, true},
				{"wildcard", []string{"br, *;q=0.4"}, true},
				{"similar token", []string{"x-gzip, gzip-other"}, false},
				{"invalid quality", []string{"gzip;q=bad"}, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					req := httptest.NewRequest(http.MethodGet, path, nil)
					for _, enc := range tc.encodings {
						req.Header.Add("Accept-Encoding", enc)
					}
					resp := httptest.NewRecorder()
					mux.ServeHTTP(resp, req)
					want := ""
					if tc.compressed {
						want = "gzip"
					}
					if got := resp.Header().Get("Content-Encoding"); resp.Code != http.StatusOK || got != want {
						t.Fatalf("HTTP %d Content-Encoding %q, want 200 %q", resp.Code, got, want)
					}
					if !slices.Contains(resp.Header().Values("Vary"), "Accept-Encoding") ||
						resp.Header().Get("Content-Type") != "application/json" {
						t.Fatalf("missing representation headers: %v", resp.Header())
					}
					body := resp.Body.Bytes()
					if tc.compressed {
						zr, err := gzip.NewReader(resp.Body)
						if err != nil {
							t.Fatal(err)
						}
						defer zr.Close()
						body, err = io.ReadAll(zr)
						if err != nil {
							t.Fatal(err)
						}
					}
					if !json.Valid(body) || !bytes.Equal(body, baseline.Body.Bytes()) || !bytes.Contains(body, []byte("gzip-route")) &&
						!bytes.Contains(body, []byte("enqueued")) {
						t.Fatalf("JSON representation changed: %s", body)
					}
				})
			}

			t.Run("HEAD", func(t *testing.T) {
				req := httptest.NewRequest(http.MethodHead, path, nil)
				req.Header.Set("Accept-Encoding", "gzip")
				resp := httptest.NewRecorder()
				mux.ServeHTTP(resp, req)
				if resp.Code != http.StatusOK || resp.Header().Get("Content-Encoding") != "gzip" ||
					resp.Header().Get("Content-Type") != "application/json" ||
					!slices.Contains(resp.Header().Values("Vary"), "Accept-Encoding") || resp.Body.Len() != 0 {
					t.Fatalf("HEAD HTTP %d headers %v body length %d", resp.Code, resp.Header(), resp.Body.Len())
				}
			})
		})
	}
}

func TestQueueBoardSlimWireSize(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	rng := rand.New(rand.NewPCG(137, 123))
	// Independent synthetic data prevents gzip alone from satisfying the
	// size target without field trimming. Reproduce the heavy top 10 rows
	// and the roughly 459-row mix measured on the live board.
	payload := func(size int) string {
		data := make([]byte, size*3/4)
		for i := range data {
			data[i] = byte(rng.Uint32())
		}
		return base64.RawStdEncoding.EncodeToString(data)
	}
	for i := range 273 {
		item := &queueItem{Kind: queueKindOrder, Title: fmt.Sprintf("队列事项 %d", i), Board: "A", Line: "maintenance"}
		if i < 10 {
			item.Priority = "P0"
			item.Evidence = []string{payload(280000)}
			item.Prompt, item.DispatchBody = payload(64000), payload(14000)
		} else {
			item.Evidence = []string{payload(6400)}
			item.Prompt, item.DispatchBody = payload(1500), payload(900)
		}
		seedSlimBoardItem(e, item)
	}
	for range 186 {
		seedSlimBoardItem(e, &queueItem{Kind: queueKindCompletion, Prompt: payload(1000)})
	}
	mux := http.NewServeMux()
	e.c.register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.DisableCompression = true
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	read := func(path, encoding string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if encoding != "" {
			req.Header.Set("Accept-Encoding", encoding)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if got := resp.Header.Get("Content-Encoding"); resp.StatusCode != http.StatusOK || got != encoding {
			t.Fatalf("%s HTTP %d encoding %q, want 200 %q", path, resp.StatusCode, got, encoding)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return len(body)
	}

	var before, after int
	for _, tc := range []struct{ name, previous, slim string }{
		{"items", "/v1/queue/items?limit=1000", "/v1/queue/items?limit=1000&kind=order&view=summary"},
		{"bottleneck", "/v1/queue/bottleneck", "/v1/queue/bottleneck?view=summary"},
	} {
		full, compressed := read(tc.previous, ""), read(tc.slim, "gzip")
		t.Logf("%s: %d bytes -> %d bytes (%.2fx)", tc.name, full, compressed, float64(full)/float64(compressed))
		before += full
		after += compressed
	}
	t.Logf("total: %d bytes -> %d bytes (%.2fx)", before, after, float64(before)/float64(after))
	if before < 50*after {
		t.Fatalf("wire payload reduction under 50x: %d -> %d bytes", before, after)
	}
}

func TestQueueBoardHTMLRequestsSlimViewsAndThrottles(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	mux := http.NewServeMux()
	e.c.register(mux)
	resp := httptest.NewRecorder()
	mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/board", nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("board HTTP %d", resp.Code)
	}
	for _, token := range []string{
		`kind: "order"`, `view: "summary"`, "/v1/queue/bottleneck?view=summary",
		"20000", "document.hidden", "visibilitychange", `loadJSON(path + "/events", signal)`,
	} {
		if !strings.Contains(resp.Body.String(), token) {
			t.Errorf("board HTML missing %q", token)
		}
	}
}
