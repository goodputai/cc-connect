//go:build !windows

package core_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/agent/codex"
	"github.com/chenhg5/cc-connect/core"
)

// Run only the wire peer as a helper process. The stdio reader, Codex
// adapter, Engine, queue executor, and empty_response check are production code.
func TestR7GateStdio(t *testing.T) {
	if os.Getenv("CC_TEST_CODEX_PEER") == "1" {
		serveR7GatePeer()
		os.Exit(0)
	}
	for _, delay := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "hold_refusal"}[delay], func(t *testing.T) {
			testR7GateStdio(t, delay)
		})
	}
}
func testR7GateStdio(t *testing.T, delay bool) {
	dir := t.TempDir()
	t.Setenv("R7_GATE", filepath.Join(dir, "gate"))
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CC_TEST_CODEX_BIN", path)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(dir, "codex"), []byte("#!/bin/sh\nexport CC_TEST_CODEX_PEER=1\nexec \"$CC_TEST_CODEX_BIN\" -test.run='^TestR7GateStdio$'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a, err := codex.New(map[string]any{"work_dir": dir, "backend": "app_server", "app_server_url": "stdio", "codex_home": dir})
	if err != nil {
		t.Fatal(err)
	}
	core.CheckR7QueueGate(t, a, delay)
}

func serveR7GatePeer() {
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		var req struct {
			ID     *int
			Method string
		}
		if json.Unmarshal(input.Bytes(), &req) != nil || req.ID == nil {
			continue
		}
		result := "{}"
		switch req.Method {
		case "thread/start", "thread/resume":
			result = `{"thread":{"id":"parent"}}`
		case "turn/start":
			f, err := os.OpenFile(os.Getenv("R7_GATE")+".writes", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				panic(err)
			}
			_, _ = f.WriteString("1")
			_ = f.Close()
			result = `{"turn":{"id":"p1"}}`
		}
		fmt.Printf(`{"id":%d,"result":%s}`+"\n", *req.ID, result)
		if req.Method != "turn/start" {
			continue
		}
		fmt.Println(`{"method":"turn/started","params":{"threadId":"parent","turn":{"id":"p1","status":"inProgress"}}}
{"method":"item/started","params":{"threadId":"parent","turnId":"p1","item":{"type":"commandExecution","command":"work"}}}
{"method":"turn/started","params":{"threadId":"child","turn":{"id":"c1","status":"inProgress"}}}
{"method":"turn/completed","params":{"threadId":"child","turn":{"id":"c1","status":"interrupted"}}}
{"method":"thread/status/changed","params":{"threadId":"child","status":{"type":"idle"}}}
{"method":"item/completed","params":{"threadId":"child","turnId":"c2","item":{"type":"agentMessage","text":"CHILD_PRIVATE"}}}
{"method":"turn/completed","params":{"threadId":"child","turn":{"id":"c2","status":"completed"}}}
{"method":"item/completed","params":{"threadId":"parent","turnId":"p1","item":{"type":"agentMessage","text":"PARENT_DONE"}}}
{"method":"turn/completed","params":{"threadId":"parent","turn":{"id":"p1","status":"completed"}}}`)
		fmt.Println(`{"method":"turn/started","params":{"threadId":"parent","turn":{"id":"b","status":"inProgress"}}}`)
		go func() {
			deadline := time.Now().Add(7 * time.Second)
			for {
				if _, err := os.Stat(os.Getenv("R7_GATE")); err == nil {
					break
				}
				if time.Now().After(deadline) {
					return
				}
				time.Sleep(time.Millisecond)
			}
			fmt.Println(`{"method":"item/completed","params":{"threadId":"parent","turnId":"b","item":{"type":"agentMessage","text":"B_TAIL"}}}
{"method":"turn/completed","params":{"threadId":"parent","turn":{"id":"b","status":"completed"}}}`)
		}()
	}
}
