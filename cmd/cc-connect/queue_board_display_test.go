package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestQueueCommandsShowBoardLabels(t *testing.T) {
	items := []map[string]any{
		{"id": "q_pending", "state": "待办"},
		{"id": "q_queued", "state": "待办", "executor": map[string]string{"instance": "henry"}},
		{"id": "q_failed", "state": "待办", "last_error": "lost-finish"},
		{"id": "q_active", "state": "进行中"},
		{"id": "q_delivery", "state": "完成", "result": "交付"},
		{"id": "q_blocked", "state": "完成", "result": "阻塞"},
		{"id": "q_resolved", "state": "完成", "result": "阻塞", "resolved_by": "q_next"},
		{"id": "q_cancelled", "state": "取消"},
		{"id": "q_date", "state": "待办", "due": "2026-11-28"},
		{"id": "q_later", "state": "待办", "due": "2026-11-29 09:30"},
	}
	seenViews := map[string]string{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
		seenViews["list"] = r.URL.Query().Get("view")
		json.NewEncoder(w).Encode(items)
	})
	mux.HandleFunc("GET /v1/queue/bottleneck", func(w http.ResponseWriter, r *http.Request) {
		seenViews["bottleneck"] = r.URL.Query().Get("view")
		var rows []map[string]any
		for _, item := range items {
			rows = append(rows, map[string]any{"item": item, "reason": "ranking"})
		}
		json.NewEncoder(w).Encode(rows)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, command := range []string{"list", "bottleneck"} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			if err := queueCommand([]string{command, "--board", "A", "--center", server.URL}, &output); err != nil {
				t.Fatal(err)
			}
			if seenViews[command] != "summary" {
				t.Fatalf("%s sent view=%q, want summary", command, seenViews[command])
			}
			for _, want := range []string{"q_pending [待办]", "q_queued [待办/排队]", "q_failed [待办/失败退回]",
				"q_active [进行中]", "q_delivery [完成/交付]", "q_blocked [完成/阻塞（未解决）]",
				"q_resolved [完成/阻塞（已被 q_next 解决）]", "q_cancelled [取消]"} {
				if !strings.Contains(output.String(), want) {
					t.Errorf("missing %q in %s", want, output.String())
				}
			}
			if command == "list" && (!strings.HasPrefix(output.String(), "q_date ") ||
				strings.Index(output.String(), "q_later ") < 0) {
				t.Errorf("date-only due did not sort before later due: %s", output.String())
			}
		})
	}
}

func TestQueueListPaginationDescAndLegacyAscAndWindowFlags(t *testing.T) {
	for _, desc := range []bool{true, false} {
		name := "asc"
		if desc {
			name = "desc"
		}
		t.Run(name, func(t *testing.T) {
			var cursors []string
			var gotAll, gotTerminalSince string
			mux := http.NewServeMux()
			mux.HandleFunc("GET /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if q.Get("view") != "summary" {
					t.Errorf("expected view=summary, got %q", q.Get("view"))
				}
				gotAll = q.Get("all")
				gotTerminalSince = q.Get("terminal_since")
				if b := q.Get("before"); b != "" {
					cursors = append(cursors, "before="+b)
				} else if a := q.Get("after"); a != "" {
					cursors = append(cursors, "after="+a)
				} else {
					cursors = append(cursors, "first")
				}
				const total = 1002
				var rows []map[string]any
				if desc {
					start := total
					if b := q.Get("before"); b != "" {
						v, _ := strconv.Atoi(b)
						start = v - 1
					}
					for seq := start; seq >= 1 && len(rows) < 1000; seq-- {
						rows = append(rows, map[string]any{"id": fmt.Sprintf("q_%04d", seq), "seq": seq, "state": "待办"})
					}
				} else {
					start := 1
					if a := q.Get("after"); a != "" {
						v, _ := strconv.Atoi(a)
						start = v + 1
					}
					for seq := start; seq <= total && len(rows) < 1000; seq++ {
						rows = append(rows, map[string]any{"id": fmt.Sprintf("q_%04d", seq), "seq": seq, "state": "待办"})
					}
				}
				json.NewEncoder(w).Encode(rows)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			var out bytes.Buffer
			args := []string{"list", "--board", "A", "--center", server.URL}
			if desc {
				args = append(args, "--all")
			} else {
				args = append(args, "--terminal-since", "2026-12-01T00:00:00Z")
			}
			if err := queueCommand(args, &out); err != nil {
				t.Fatalf("queueCommand failed: %v", err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(lines) != 1002 {
				t.Fatalf("got %d lines, want 1002", len(lines))
			}
			if desc {
				if gotAll != "true" || strings.Join(cursors, ",") != "first,before=3" {
					t.Fatalf("desc flags/cursors = all=%q cursors=%v", gotAll, cursors)
				}
			} else {
				if gotTerminalSince != "2026-12-01T00:00:00Z" || strings.Join(cursors, ",") != "first,after=1000" {
					t.Fatalf("asc flags/cursors = terminal_since=%q cursors=%v", gotTerminalSince, cursors)
				}
			}
		})
	}
	var out bytes.Buffer
	err := queueCommand([]string{"list", "--board", "A", "--center", "http://127.0.0.1:9", "--all", "--terminal-since", "2026-12-01T00:00:00Z"}, &out)
	if err == nil || !strings.Contains(err.Error(), "cannot combine --all with --terminal-since") {
		t.Fatalf("expected conflict error, got %v", err)
	}

	// Exact 1000-item DESC boundary (lastSeq == 1 -> next page before=1 returns []) + --json.
	t.Run("exact_1000_desc_json", func(t *testing.T) {
		calls := 0
		mux := http.NewServeMux()
		mux.HandleFunc("GET /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls == 1 {
				rows := make([]map[string]any, 1000)
				for i := range rows {
					seq := 1000 - i
					rows[i] = map[string]any{"id": fmt.Sprintf("q_%04d", seq), "seq": seq, "state": "待办"}
				}
				json.NewEncoder(w).Encode(rows)
				return
			}
			if r.URL.Query().Get("before") != "1" {
				t.Errorf("second page before=%q, want 1", r.URL.Query().Get("before"))
			}
			json.NewEncoder(w).Encode([]map[string]any{})
		})
		srv := httptest.NewServer(mux)
		defer srv.Close()
		var buf bytes.Buffer
		if err := queueCommand([]string{"list", "--board", "A", "--json", "--center", srv.URL}, &buf); err != nil {
			t.Fatalf("exact 1000 --json failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 1000 || calls != 2 {
			t.Fatalf("lines=%d calls=%d", len(lines), calls)
		}
		var first map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &first); err != nil || first["id"] != "q_0001" {
			t.Fatalf("first=%v err=%v", first, err)
		}
	})

	// Negative controls: equal firstSeq/lastSeq and overlapping/flipped pages must fail cleanly.
	for _, tc := range []struct {
		name  string
		pages [][]int
	}{
		{"equal_seq", [][]int{{50, 50}}},
		{"desc_overlap", [][]int{{2000, 1001}, {1005, 500}}},
		{"direction_flip", [][]int{{2000, 1001}, {100, 900}}},
	} {
		t.Run("bad_cursor_"+tc.name, func(t *testing.T) {
			page := 0
			mux := http.NewServeMux()
			mux.HandleFunc("GET /v1/queue/items", func(w http.ResponseWriter, r *http.Request) {
				bounds := tc.pages[min(page, len(tc.pages)-1)]
				page++
				rows := make([]map[string]any, 1000)
				rows[0] = map[string]any{"id": "q_first", "seq": bounds[0], "state": "待办"}
				for i := 1; i < 999; i++ {
					rows[i] = map[string]any{"id": fmt.Sprintf("q_%d", i), "seq": bounds[0], "state": "待办"}
				}
				rows[999] = map[string]any{"id": "q_last", "seq": bounds[1], "state": "待办"}
				json.NewEncoder(w).Encode(rows)
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			var buf bytes.Buffer
			if err := queueCommand([]string{"list", "--board", "A", "--center", srv.URL}, &buf); err == nil {
				t.Fatalf("%s unexpectedly succeeded", tc.name)
			}
		})
	}
}
