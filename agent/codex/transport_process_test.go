//go:build !windows

package codex

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// Exercise os/exec and the wire reader, including a child process holding
// the write descriptor after the app-server has exited. No real CLI needed.
func TestTransportProcessExit(t *testing.T) {
	for _, mode := range []string{"exit", "inherited", "parent"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			script := `#!/bin/sh
read -r start
echo '{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"t","status":"inProgress"}}}'
echo '{"method":"item/started","params":{"threadId":"thread-1","turnId":"t","item":{"type":"commandExecution","command":"signal"}}}'
read -r release
echo '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"t","status":"failed","error":{"message":"last-frame"}}}}'
if [ "$CC_DESCRIPTOR" = inherited ]; then sleep 3 & fi
exit 7
`
			if err := os.WriteFile(filepath.Join(dir, "codex"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := &appServerSession{ctx: ctx, cancel: cancel, workDir: dir, events: make(chan core.Event, 1), extraEnv: []string{"CC_DESCRIPTOR=" + mode}}
			s.threadID.Store("thread-1")
			s.alive.Store(true)
			if err := s.connect(); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			sent := make(chan error, 1)
			go func() { sent <- s.Send("parent", "p", nil, nil) }()
			select {
			case ev := <-s.events:
				if ev.Type != core.EventToolUse {
					t.Fatalf("no progress: %+v", ev)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no startup")
			}
			out := make(chan string, 4)
			for _, id := range []string{"one", "two"} {
				if err := s.EnqueueMidTurn(core.DeferredMessage{MessageID: id, Files: []core.FileAttachment{{FileName: "note"}}, Notify: deferredNotify(out)}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "parent" {
				cancel()
			} else if err := s.notify("release", nil); err != nil {
				t.Fatal(err)
			}
			select {
			case <-s.TransportDone():
			case <-time.After(2200 * time.Millisecond):
				t.Fatal("exit did not interrupt the pending RPC")
			}
			var err error
			select {
			case err = <-sent:
			case <-time.After(3 * time.Second):
				t.Fatal("pending start")
			}
			if err == nil {
				t.Fatal("unacknowledged start succeeded")
			}
			if mode != "parent" {
				var marker interface{ TurnCompleted() bool }
				if !errors.As(err, &marker) || !marker.TurnCompleted() {
					t.Fatalf("lost completed frame: %v", err)
				}
				select {
				case ev := <-s.events:
					if !ev.Done || ev.Error == nil || ev.Error.Error() != "last-frame" {
						t.Fatalf("terminal %+v", ev)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("missing terminal")
				}
			}
			select {
			case _, ok := <-s.events:
				if ok {
					t.Error("extra event")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("reader retained")
			}
			for range 2 {
				select {
				case got := <-out:
					if mode == "parent" && got != core.DeferredCanceled || mode != "parent" && (got == "" || got == core.DeferredCanceled || !strings.Contains(err.Error(), got)) {
						t.Fatalf("callback %q, err %v", got, err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("attachment abandoned")
				}
			}
			s.Close()
			if len(out) != 0 || s.PendingMidTurnMessages() != 0 || s.Alive() {
				t.Fatal("residual state")
			}
		})
	}
}
