package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type testHandler struct {
	mu            sync.Mutex
	notifications []struct {
		method string
		params json.RawMessage
	}
	onRequest func(*Request)
}

func (h *testHandler) HandleNotification(method string, params json.RawMessage) {
	h.mu.Lock()
	h.notifications = append(h.notifications, struct {
		method string
		params json.RawMessage
	}{method: method, params: append(json.RawMessage(nil), params...)})
	h.mu.Unlock()
}

func (h *testHandler) HandleRequest(req *Request) {
	if h.onRequest != nil {
		h.onRequest(req)
	}
}

func TestConnCallNotifyAndInboundRequest(t *testing.T) {
	clientToAgentR, clientToAgentW := io.Pipe()
	agentToClientR, agentToClientW := io.Pipe()
	defer clientToAgentR.Close()
	defer clientToAgentW.Close()
	defer agentToClientR.Close()
	defer agentToClientW.Close()

	reqReceived := make(chan string, 1)
	handler := &testHandler{
		onRequest: func(req *Request) {
			reqReceived <- req.Method
			_ = req.Reply(map[string]any{"outcome": "selected"})
		},
	}

	conn := NewConn(agentToClientR, clientToAgentW, handler)
	defer conn.Close()

	// Simulated agent loop.
	go func() {
		scanner := bufio.NewScanner(clientToAgentR)
		for scanner.Scan() {
			var msg map[string]json.RawMessage
			if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
				continue
			}
			var method string
			_ = json.Unmarshal(msg["method"], &method)
			switch method {
			case MethodInitialize:
				resp := map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result": InitializeResponse{
						ProtocolVersion: ProtocolVersion,
						AgentCapabilities: AgentCapabilities{
							LoadSession: true,
						},
					},
				}
				b, _ := json.Marshal(resp)
				_, _ = agentToClientW.Write(append(b, '\n'))
			case "fail/auth":
				resp := map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"error": map[string]any{
						"code":    CodeAuthRequired,
						"message": "login required",
					},
				}
				b, _ := json.Marshal(resp)
				_, _ = agentToClientW.Write(append(b, '\n'))
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var initResp InitializeResponse
	if err := conn.Call(ctx, MethodInitialize, InitializeRequest{ProtocolVersion: ProtocolVersion}, &initResp); err != nil {
		t.Fatalf("Call(initialize): %v", err)
	}
	if initResp.ProtocolVersion != ProtocolVersion || !initResp.AgentCapabilities.LoadSession {
		t.Fatalf("unexpected init response: %+v", initResp)
	}

	err := conn.Call(ctx, "fail/auth", nil, nil)
	if !IsAuthRequired(err) {
		t.Fatalf("expected IsAuthRequired error, got: %v", err)
	}

	// Send notification and inbound permission request from agent.
	_, _ = agentToClientW.Write([]byte(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1"}}` + "\n"))
	_, _ = agentToClientW.Write([]byte(`{"jsonrpc":"2.0","id":99,"method":"session/request_permission","params":{"sessionId":"s1"}}` + "\n"))

	select {
	case m := <-reqReceived:
		if m != MethodRequestPermission {
			t.Fatalf("inbound request method = %q, want %q", m, MethodRequestPermission)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for inbound request")
	}

	handler.mu.Lock()
	gotNotifs := len(handler.notifications)
	handler.mu.Unlock()
	if gotNotifs != 1 {
		t.Fatalf("notifications = %d, want 1", gotNotifs)
	}
}

func TestConnCloseWakesPendingCall(t *testing.T) {
	clientToAgentR, clientToAgentW := io.Pipe()
	agentToClientR, agentToClientW := io.Pipe()
	defer clientToAgentR.Close()
	defer clientToAgentW.Close()
	defer agentToClientR.Close()
	defer agentToClientW.Close()

	// Drain client writes so Call does not block on pipe write.
	go func() { _, _ = io.Copy(io.Discard, clientToAgentR) }()

	conn := NewConn(agentToClientR, clientToAgentW, nil)
	errCh := make(chan error, 1)
	go func() {
		errCh <- conn.Call(context.Background(), "slow/method", nil, nil)
	}()

	time.Sleep(20 * time.Millisecond)
	conn.Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending Call did not wake on Close")
	}
}

func TestProcessDirectAndShellSentinel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Direct launch
	proc, err := Start(ctx, LaunchOptions{
		Argv: []string{"/bin/sh", "-c", "printf 'hello-direct\\n'"},
	})
	if err != nil {
		t.Fatalf("Start direct: %v", err)
	}
	defer proc.Close()
	out, err := io.ReadAll(proc.Stdout())
	if err != nil {
		t.Fatalf("read direct stdout: %v", err)
	}
	if strings.TrimSpace(string(out)) != "hello-direct" {
		t.Fatalf("direct stdout = %q, want hello-direct", string(out))
	}

	// Shell sentinel launch discards pre-exec noise.
	shellProc, err := Start(ctx, LaunchOptions{
		Shell:     "/bin/sh",
		ShellArgs: []string{},
		Command:   "printf 'hello-shell\\n'",
	})
	if err != nil {
		t.Fatalf("Start shell: %v", err)
	}
	defer shellProc.Close()
	shellOut, err := io.ReadAll(shellProc.Stdout())
	if err != nil {
		t.Fatalf("read shell stdout: %v", err)
	}
	if strings.TrimSpace(string(shellOut)) != "hello-shell" {
		t.Fatalf("shell stdout = %q, want hello-shell", string(shellOut))
	}
}

func TestHoldAttachDetachReattachAndTerminate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dir, err := os.MkdirTemp("/tmp", "ryn-acp-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socketPath := filepath.Join(dir, "h.sock")
	spec := HoldSpec{
		Socket: socketPath,
		Key:    "session-test-1",
		Launch: LaunchOptions{
			// Echo stdin lines back as stdout lines so we can verify round-trip + persistence.
			Argv: []string{"/bin/sh", "-c", "while IFS= read -r line; do printf '%s\\n' \"$line\"; done"},
		},
	}

	if err := StartHold(ctx, spec); err != nil {
		t.Fatalf("StartHold: %v", err)
	}

	// First attach: save state and detach without killing the underlying process.
	first, err := Attach(ctx, socketPath, spec.Key)
	if err != nil {
		t.Fatalf("first Attach: %v", err)
	}
	firstPID := first.PID()
	if firstPID <= 0 {
		t.Fatalf("expected positive PID, got %d", firstPID)
	}
	first.SetState([]byte(`{"acpSessionId":"sess-42"}`))
	// Write one line through holder and read it back.
	if _, err := first.Stdin().Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}` + "\n")); err != nil {
		t.Fatalf("write stdin: %v", err)
	}
	line, err := bufio.NewReader(first.Stdout()).ReadString('\n')
	if err != nil || !strings.Contains(line, `"ping"`) {
		t.Fatalf("unexpected echoed line: %q err=%v", line, err)
	}
	first.Detach()

	// Wrong key must be rejected with ErrHoldMismatch.
	if _, err := Attach(ctx, socketPath, "wrong-key"); !errors.Is(err, ErrHoldMismatch) {
		t.Fatalf("wrong key err = %v, want ErrHoldMismatch", err)
	}

	// Second attach must see same PID, NextID >= 1, and saved state.
	second, err := Attach(ctx, socketPath, spec.Key)
	if err != nil {
		t.Fatalf("second Attach: %v", err)
	}
	if second.PID() != firstPID {
		t.Fatalf("reattached PID = %d, want %d", second.PID(), firstPID)
	}
	if second.Info().NextID < 1 {
		t.Fatalf("reattached NextID = %d, want >= 1", second.Info().NextID)
	}
	if !strings.Contains(string(second.Info().State), "sess-42") {
		t.Fatalf("reattached State = %q, want sess-42", string(second.Info().State))
	}

	go func() { _, _ = io.Copy(io.Discard, second.Stdout()) }()
	second.Close()
	select {
	case <-second.Exited():
	case <-time.After(8 * time.Second):
		t.Fatal("holder did not exit after Close")
	}
}
