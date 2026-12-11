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
	"time"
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

			byID := func(rows []map[string]json.RawMessage, id string) map[string]json.RawMessage {
				t.Helper()
				for _, row := range rows {
					var got string
					if err := json.Unmarshal(row["id"], &got); err == nil && got == id {
						return row
					}
				}
				t.Fatalf("missing item %s in %v", id, rows)
				return nil
			}
			summaryRows := read("?view=summary&include=history")
			if path == "/v1/queue/items" {
				var firstID, secondID string
				_ = json.Unmarshal(summaryRows[0]["id"], &firstID)
				_ = json.Unmarshal(summaryRows[1]["id"], &secondID)
				if firstID != explicit.ID || secondID != item.ID {
					t.Fatalf("default items order = [%s, %s], want seq DESC [%s, %s]", firstID, secondID, explicit.ID, item.ID)
				}
			}
			summaryItem := byID(summaryRows, item.ID)
			summaryExplicit := byID(summaryRows, explicit.ID)
			title := strings.Repeat("测", 119) + "…"
			want := map[string]string{
				"id": item.ID, "kind": queueKindOrder, "title": title, "state": queueStatusQueued,
				"status": queueStatusQueued, "display_status": queueStatusQueued + "/排队",
				"line": item.Line, "batch": item.Batch, "owner": item.Owner, "board": item.Board,
				"prompt": "", "priority": "P2", "session_key": qcKey,
			}
			for key, expected := range want {
				var got string
				if err := json.Unmarshal(summaryItem[key], &got); err != nil || got != expected {
					t.Errorf("summary %q = %q (err=%v), want %q", key, got, err, expected)
				}
			}
			var gotTitle string
			if err := json.Unmarshal(summaryItem["title"], &gotTitle); err != nil ||
				!utf8.ValidString(gotTitle) || utf8.RuneCountInString(gotTitle) != 120 {
				t.Errorf("fallback title is not a valid 120-rune string: %q", gotTitle)
			}
			if got := string(summaryExplicit["title"]); got != `"explicit title"` {
				t.Errorf("explicit title changed: %s", got)
			}
			for _, key := range []string{"dispatch_body", "dispatch_queue", "coalesced_completions", "steers", "evidence", "tail", "history"} {
				if len(summaryItem[key]) != 0 {
					t.Errorf("summary retained %s", key)
				}
			}
			if !bytes.Equal(request("", http.StatusOK).Body.Bytes(), request("?view=summary", http.StatusOK).Body.Bytes()) {
				t.Fatal("default and explicit summary views differ")
			}
			for _, query := range []string{"?view=full", "?view=full&include=history"} {
				full := byID(read(query), item.ID)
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
				{"?view=compact", "unknown view filter"},
				{"?kind=anything", "unknown kind filter"},
				{"?order=sideways", "unknown order filter"},
				{"?all=yes", "all must be true or false"},
				{"?all=true&terminal_since=2026-12-01T00:00:00Z", "cannot combine all=true with terminal_since"},
				{"?before=0", "before must be a positive item seq"},
				{"?after=-1", "after must be a non-negative item seq"},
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
		kind     string
		descSeqs []int64
		ascSeqs  []int64
	}{
		{queueKindOrder, []int64{5, 3, 1}, []int64{1, 3, 5}},
		{queueKindCompletion, []int64{6, 4, 2}, []int64{2, 4, 6}},
	} {
		t.Run(tc.kind+"_desc", func(t *testing.T) {
			var seen []int64
			before := int64(0)
			for _, wantCount := range []int{2, 1, 0} {
				resp := httptest.NewRecorder()
				path := fmt.Sprintf("/v1/queue/items?kind=%s&limit=2", tc.kind)
				if before > 0 {
					path += fmt.Sprintf("&before=%d", before)
				}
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
					before = item.Seq
				}
			}
			if !slices.Equal(seen, tc.descSeqs) {
				t.Fatalf("desc filtered page order = %v, want %v", seen, tc.descSeqs)
			}
		})
		t.Run(tc.kind+"_asc", func(t *testing.T) {
			var seen []int64
			after := int64(0)
			for _, wantCount := range []int{2, 1, 0} {
				resp := httptest.NewRecorder()
				path := fmt.Sprintf("/v1/queue/items?kind=%s&order=asc&view=summary&after=%d&limit=2", tc.kind, after)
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
			if !slices.Equal(seen, tc.ascSeqs) {
				t.Fatalf("asc filtered page order = %v, want %v", seen, tc.ascSeqs)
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
		{"items", "/v1/queue/items?limit=1000&view=full&all=true", "/v1/queue/items?limit=1000&kind=order"},
		{"bottleneck", "/v1/queue/bottleneck?view=full", "/v1/queue/bottleneck"},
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
		`query.set("before", rows.at(-1).seq)`,
		"20000", "document.hidden", "visibilitychange", `loadJSON(path + "/events", signal)`,
	} {
		if !strings.Contains(resp.Body.String(), token) {
			t.Errorf("board HTML missing %q", token)
		}
	}
}

func TestQueueBoardDefaultTerminalWindowsAndRelaxation(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	mux := http.NewServeMux()
	e.c.register(mux)

	// Day 0: open items + items that will exceed 7d / 24h closed cutoffs.
	openOldOrder := &queueItem{Kind: queueKindOrder, Board: "A", Title: "open-old-order", Prompt: "secret-open-order"}
	seedSlimBoardItem(e, openOldOrder)
	openOldComp := &queueItem{Kind: queueKindCompletion, Board: "A", Title: "open-old-comp", Prompt: "secret-open-comp"}
	seedSlimBoardItem(e, openOldComp)

	closedOldOrder := &queueItem{Kind: queueKindOrder, Board: "A", Title: "closed-old-order", Prompt: "secret-old-order"}
	seedSlimBoardItem(e, closedOldOrder)
	requireQueuePatch(t, e.c, closedOldOrder.ID, setQueueState(queueStatusDone, "done-8d-ago"), http.StatusOK)

	cancelledOldOrder := &queueItem{Kind: queueKindOrder, Board: "A", Title: "cancelled-old-order", Prompt: "secret-cancelled"}
	seedSlimBoardItem(e, cancelledOldOrder)
	requireQueuePatch(t, e.c, cancelledOldOrder.ID, setQueueState(queueStatusCancelled, "cancelled-8d-ago"), http.StatusOK)

	// Unresolved blocker >7d old must still surface in /v1/queue/bottleneck.
	t0 := e.c.now()
	oldBlocker := &queueItem{
		Kind: queueKindOrder, Board: "A", Title: "old-unresolved-blocker", Prompt: "secret-blocker",
	}
	seedSlimBoardItem(e, oldBlocker)
	e.c.mu.Lock()
	oldBlocker.Status = queueStatusDone
	oldBlocker.Result = queueResultBlocked
	oldBlocker.FinishedAt = &t0
	oldBlocker.WaitsSince = &t0
	e.c.mu.Unlock()

	// Advance 2 days (total 2d): closed order at day 2 will be 6d old at day 8 (within 7d).
	e.advance(2 * 24 * time.Hour)
	closedRecentOrder := &queueItem{Kind: queueKindOrder, Board: "A", Title: "closed-recent-order", Prompt: "secret-recent-order"}
	seedSlimBoardItem(e, closedRecentOrder)
	requireQueuePatch(t, e.c, closedRecentOrder.ID, setQueueState(queueStatusDone, "done-6d-ago"), http.StatusOK)

	// Advance to day 7 minus 1h (closedOldComp will be 25h old at day 8).
	e.advance(5*24*time.Hour - time.Hour)
	closedOldComp := &queueItem{Kind: queueKindCompletion, Board: "A", Title: "closed-old-comp", Prompt: "secret-old-comp"}
	seedSlimBoardItem(e, closedOldComp)
	requireQueuePatch(t, e.c, closedOldComp.ID, setQueueState(queueStatusDone, "comp-25h-ago"), http.StatusOK)

	// Advance 2h (closedRecentComp will be 23h old at day 8).
	e.advance(2 * time.Hour)
	closedRecentComp := &queueItem{Kind: queueKindCompletion, Board: "A", Title: "closed-recent-comp", Prompt: "secret-recent-comp"}
	seedSlimBoardItem(e, closedRecentComp)
	requireQueuePatch(t, e.c, closedRecentComp.ID, setQueueState(queueStatusDone, "comp-23h-ago"), http.StatusOK)

	// Advance remaining 23h to day 8.
	e.advance(23 * time.Hour)

	fetchIDs := func(path string) ([]string, []queueItem) {
		t.Helper()
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, path, nil))
		if resp.Code != http.StatusOK {
			t.Fatalf("%s HTTP %d: %s", path, resp.Code, resp.Body)
		}
		var rows []queueItem
		if err := json.Unmarshal(resp.Body.Bytes(), &rows); err != nil {
			t.Fatalf("%s decode: %v", path, err)
		}
		ids := make([]string, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
		}
		return ids, rows
	}

	// Default: open items (regardless of age) + closed orders within 7d + closed completions within 24h, newest first, summary view.
	gotDefault, defaultRows := fetchIDs("/v1/queue/items?board=A")
	wantDefault := []string{closedRecentComp.ID, closedRecentOrder.ID, openOldComp.ID, openOldOrder.ID}
	if !slices.Equal(gotDefault, wantDefault) {
		t.Fatalf("default list = %v, want %v", gotDefault, wantDefault)
	}
	for _, row := range defaultRows {
		if row.Prompt != "" {
			t.Fatalf("default list leaked prompt for %s: %q", row.ID, row.Prompt)
		}
	}

	// all=true relaxes both 7d order and 24h completion default windows.
	gotAll, _ := fetchIDs("/v1/queue/items?board=A&all=true")
	for _, id := range []string{openOldOrder.ID, openOldComp.ID, closedOldOrder.ID, cancelledOldOrder.ID, oldBlocker.ID, closedRecentOrder.ID, closedOldComp.ID, closedRecentComp.ID} {
		if !slices.Contains(gotAll, id) {
			t.Fatalf("all=true missing %s: %v", id, gotAll)
		}
	}

	// Explicit terminal_since relaxes (>7d / >24h) or tightens (e.g. 24h).
	relaxCutoff := e.c.now().Add(-10 * 24 * time.Hour).UTC().Format(time.RFC3339)
	gotRelaxed, _ := fetchIDs("/v1/queue/items?board=A&terminal_since=" + relaxCutoff)
	if len(gotRelaxed) != len(gotAll) {
		t.Fatalf("terminal_since=-10d returned %d items, want %d (%v)", len(gotRelaxed), len(gotAll), gotRelaxed)
	}
	tightCutoff := e.c.now().Add(-24 * time.Hour).UTC().Format(time.RFC3339)
	gotTight, _ := fetchIDs("/v1/queue/items?board=A&terminal_since=" + tightCutoff)
	wantTight := []string{closedRecentComp.ID, openOldComp.ID, openOldOrder.ID}
	if !slices.Equal(gotTight, wantTight) {
		t.Fatalf("terminal_since=-24h = %v, want %v", gotTight, wantTight)
	}

	// open=true returns only open items regardless of age.
	gotOpen, _ := fetchIDs("/v1/queue/items?board=A&open=true")
	wantOpen := []string{openOldComp.ID, openOldOrder.ID}
	if !slices.Equal(gotOpen, wantOpen) {
		t.Fatalf("open=true = %v, want %v", gotOpen, wantOpen)
	}

	// Single-item lookup still returns full prompt for old closed order.
	singleResp := httptest.NewRecorder()
	mux.ServeHTTP(singleResp, httptest.NewRequest(http.MethodGet, "/v1/queue/items/"+closedOldOrder.ID, nil))
	if singleResp.Code != http.StatusOK || !strings.Contains(singleResp.Body.String(), "secret-old-order") {
		t.Fatalf("single item lookup lost prompt: HTTP %d %s", singleResp.Code, singleResp.Body)
	}

	// Exact idempotency_key lookup bypasses the default 7d terminal window.
	e.c.mu.Lock()
	e.c.items[closedOldOrder.ID].IdempotencyKey = "dispatch:B-OLD:deadbeef"
	e.c.keys["dispatch:B-OLD:deadbeef"] = closedOldOrder.ID
	e.c.mu.Unlock()
	gotByKey, _ := fetchIDs("/v1/queue/items?board=A&idempotency_key=dispatch:B-OLD:deadbeef")
	if !slices.Equal(gotByKey, []string{closedOldOrder.ID}) {
		t.Fatalf("idempotency_key lookup = %v, want [%s]", gotByKey, closedOldOrder.ID)
	}

	// after=<seq> without explicit order preserves ascending cursor order;
	// explicit order=desc&after=<seq> keeps descending order within the range.
	gotAfterDefault, _ := fetchIDs("/v1/queue/items?board=A&all=true&after=1&limit=3")
	if len(gotAfterDefault) != 3 || gotAfterDefault[0] != openOldComp.ID {
		t.Fatalf("after=1 without order = %v, want ascending starting at seq=2 (%s)", gotAfterDefault, openOldComp.ID)
	}
	gotAfterDesc, _ := fetchIDs("/v1/queue/items?board=A&all=true&order=desc&after=1&before=4")
	if !slices.Equal(gotAfterDesc, []string{closedOldOrder.ID, openOldComp.ID}) {
		t.Fatalf("order=desc&after=1&before=4 = %v, want [%s, %s]", gotAfterDesc, closedOldOrder.ID, openOldComp.ID)
	}
	gotEmptyBefore, _ := fetchIDs("/v1/queue/items?board=A&all=true&before=1")
	if len(gotEmptyBefore) != 0 {
		t.Fatalf("before=1 = %v, want empty", gotEmptyBefore)
	}

	// Bottleneck must still include >7d unresolved blocker and default to summary view.
	bnResp := httptest.NewRecorder()
	mux.ServeHTTP(bnResp, httptest.NewRequest(http.MethodGet, "/v1/queue/bottleneck?board=A", nil))
	if bnResp.Code != http.StatusOK {
		t.Fatalf("bottleneck HTTP %d: %s", bnResp.Code, bnResp.Body)
	}
	var bnRows []queueBottleneck
	if err := json.Unmarshal(bnResp.Body.Bytes(), &bnRows); err != nil {
		t.Fatal(err)
	}
	foundBlocker := false
	for _, r := range bnRows {
		if r.Item.Prompt != "" {
			t.Fatalf("default bottleneck leaked prompt for %s", r.Item.ID)
		}
		if r.Item.ID == oldBlocker.ID {
			foundBlocker = true
		}
	}
	if !foundBlocker {
		t.Fatalf("bottleneck dropped >7d unresolved blocker %s: %+v", oldBlocker.ID, bnRows)
	}
}

func TestQueueFleetGzipAndFilters(t *testing.T) {
	now := time.Now().UTC()
	started := now.Add(-2 * time.Minute)
	fleet := &queueFleet{
		peers: []*queueRemote{{name: "vps"}, {name: "n239"}},
		nodes: map[string]queueFleetNode{
			"vps": {
				Instance: "vps", Reachable: true, FetchedAt: &now,
				Sessions: []queueSession{
					{Instance: "vps", Project: "vps-claude", SessionKey: "feishu:oc_1:ou_1", State: "idle", QueueDepth: 0},
					{Instance: "vps", Project: "vps-claude", SessionKey: "feishu:oc_2:ou_1", State: "busy", TurnStartedAt: &started, QueueDepth: 1},
					{Instance: "vps", Project: "vps-claude", SessionKey: "feishu:oc_3:ou_1", State: "idle", QueueDepth: 2},
					{Instance: "vps", Project: "vps-claude", SessionKey: "feishu:oc_6:ou_1", State: "starting", QueueDepth: 0},
				},
			},
			"n239": {
				Instance: "n239", Reachable: true, FetchedAt: &now,
				Sessions: []queueSession{
					{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_4:ou_2", State: "idle", QueueDepth: 0},
					{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_5:ou_2", State: "idle", TurnStartedAt: &started, QueueDepth: 0},
				},
			},
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/fleet", func(w http.ResponseWriter, r *http.Request) {
		serveQueueFleet(w, r, fleet.snapshot())
	})

	// Verify snapshot() deep-copies Sessions so mutating a snapshot does not race with or corrupt fleet state.
	snap1 := fleet.snapshot()
	snap1[0].Sessions[0].QueueDepth = 99
	if fleet.snapshot()[0].Sessions[0].QueueDepth != 0 {
		t.Fatal("fleet.snapshot() returned aliased Sessions slice")
	}

	// Gzip negotiation + HEAD parity (gzip and plain).
	plain := httptest.NewRecorder()
	mux.ServeHTTP(plain, httptest.NewRequest(http.MethodGet, "/v1/fleet", nil))
	if plain.Code != http.StatusOK || plain.Header().Get("Content-Encoding") != "" || !slices.Contains(plain.Header().Values("Vary"), "Accept-Encoding") {
		t.Fatalf("plain /v1/fleet = HTTP %d headers=%v", plain.Code, plain.Header())
	}
	gzReq := httptest.NewRequest(http.MethodGet, "/v1/fleet", nil)
	gzReq.Header.Set("Accept-Encoding", "gzip")
	gzResp := httptest.NewRecorder()
	mux.ServeHTTP(gzResp, gzReq)
	if gzResp.Code != http.StatusOK || gzResp.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip /v1/fleet = HTTP %d encoding=%q", gzResp.Code, gzResp.Header().Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(gzResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	decompressed, err := io.ReadAll(zr)
	zr.Close()
	if err != nil || !bytes.Equal(decompressed, plain.Body.Bytes()) {
		t.Fatalf("gzip /v1/fleet mismatch: err=%v", err)
	}
	for _, enc := range []string{"gzip", ""} {
		headReq := httptest.NewRequest(http.MethodHead, "/v1/fleet", nil)
		if enc != "" {
			headReq.Header.Set("Accept-Encoding", enc)
		}
		headResp := httptest.NewRecorder()
		mux.ServeHTTP(headResp, headReq)
		if headResp.Code != http.StatusOK || headResp.Header().Get("Content-Encoding") != enc || headResp.Body.Len() != 0 {
			t.Fatalf("HEAD /v1/fleet (%q) = HTTP %d headers=%v len=%d", enc, headResp.Code, headResp.Header(), headResp.Body.Len())
		}
	}

	decode := func(query string) []queueFleetNode {
		t.Helper()
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/v1/fleet"+query, nil))
		if resp.Code != http.StatusOK {
			t.Fatalf("/v1/fleet%s HTTP %d: %s", query, resp.Code, resp.Body)
		}
		if strings.Contains(resp.Body.String(), `"sessions":null`) || strings.TrimSpace(resp.Body.String()) == "null" {
			t.Fatalf("/v1/fleet%s encoded null slice: %s", query, resp.Body)
		}
		var out []queueFleetNode
		if err := json.Unmarshal(resp.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// active=true keeps busy, starting, queue_depth>0, and turn_started_at!=nil sessions.
	active := decode("?active=true")
	if len(active) != 2 || len(active[0].Sessions) != 3 || len(active[1].Sessions) != 1 || active[1].Sessions[0].SessionKey != "feishu:oc_5:ou_2" {
		t.Fatalf("active=true = %+v", active)
	}
	// state=starting and state=busy and state=all / active=false.
	starting := decode("?state=starting")
	if len(starting) != 2 || len(starting[0].Sessions) != 1 || starting[0].Sessions[0].SessionKey != "feishu:oc_6:ou_1" || len(starting[1].Sessions) != 0 {
		t.Fatalf("state=starting = %+v", starting)
	}
	busy := decode("?state=busy")
	if len(busy) != 2 || len(busy[0].Sessions) != 1 || busy[0].Sessions[0].SessionKey != "feishu:oc_2:ou_1" || len(busy[1].Sessions) != 0 {
		t.Fatalf("state=busy = %+v", busy)
	}
	allExplicit := decode("?state=all&active=false")
	if len(allExplicit) != 2 || len(allExplicit[0].Sessions) != 4 || len(allExplicit[1].Sessions) != 2 {
		t.Fatalf("state=all&active=false = %+v", allExplicit)
	}
	missing := decode("?instance=nonexistent")
	if len(missing) != 0 {
		t.Fatalf("instance=nonexistent = %+v, want []", missing)
	}
	// instance + project + session_key filters.
	scoped := decode("?instance=n239&project=vps-haiku&session_key=feishu:oc_4:ou_2&state=idle")
	if len(scoped) != 1 || scoped[0].Instance != "n239" || len(scoped[0].Sessions) != 1 || scoped[0].Sessions[0].SessionKey != "feishu:oc_4:ou_2" {
		t.Fatalf("scoped fleet = %+v", scoped)
	}
	// Negative controls.
	for _, bad := range []struct{ query, want string }{
		{"?state=running", "unknown state filter"},
		{"?active=1", "active must be true or false"},
	} {
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/v1/fleet"+bad.query, nil))
		if resp.Code != http.StatusBadRequest || strings.TrimSpace(resp.Body.String()) != bad.want {
			t.Fatalf("/v1/fleet%s = HTTP %d %q, want 400 %q", bad.query, resp.Code, resp.Body.String(), bad.want)
		}
	}
}
