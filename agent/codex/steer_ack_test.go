package codex

import (
	"github.com/chenhg5/cc-connect/core"
	"io"
	"testing"
	"testing/synctest"
)

func TestR7AuditSteer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.stdin = &steerRPCWriter{write: func([]byte) {
			s.handleResponse(rpcResponseEnvelope{ID: 1})
			s.stopTransport(io.EOF)
		}}
		out := make(chan string, 2)
		if err := s.EnqueueMidTurn(core.DeferredMessage{Prompt: "once", Notify: deferredNotify(out)}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case val := <-out:
			if val == core.DeferredInserted {
				t.Errorf("missing result then EOF: %s", val)
			}
		default:
			t.Fatal("not settled")
		}
	})
}
