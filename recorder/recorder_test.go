package recorder_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/recorder"
)

func TestRecorderWriteReadAndDefaultCredentialRedaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "run.jsonl")
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	w, err := recorder.OpenFile(path, recorder.Options{
		Header: &recorder.Header{
			SessionID:  "sess-rec-1",
			Provider:   ryn.ProviderCodex,
			Model:      "gpt-5",
			RecordedAt: now,
		},
	})
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}

	if err := w.RecordFrame(ryn.RawFrame{
		Timestamp: now,
		SessionID: "sess-rec-1",
		TurnID:    "turn-1",
		Provider:  ryn.ProviderCodex,
		Direction: ryn.FrameIn,
		Payload:   []byte(`{"authorization":"Bearer secret_jwt_token_12345","prompt":"hello"}`),
	}); err != nil {
		t.Fatalf("RecordFrame failed: %v", err)
	}

	if err := w.RecordEvent(ryn.Event{
		Seq:       1,
		Timestamp: now.Add(10 * time.Millisecond),
		Type:      ryn.EventTextDelta,
		SessionID: "sess-rec-1",
		TurnID:    "turn-1",
		Provider:  ryn.ProviderCodex,
		Text:      "key is sk-ant-secretvalue12345678",
	}); err != nil {
		t.Fatalf("RecordEvent failed: %v", err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	rawBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rawText := string(rawBytes)
	for _, secret := range []string{"secret_jwt_token_12345", "sk-ant-secretvalue12345678"} {
		if strings.Contains(rawText, secret) {
			t.Fatalf("secret %q leaked to disk: %s", secret, rawText)
		}
	}

	records, err := recorder.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("expected 3 records (header + frame + event), got %d", len(records))
	}
	if records[0].Kind != recorder.RecordHeader || records[0].Header.SessionID != "sess-rec-1" {
		t.Fatalf("unexpected header record: %+v", records[0])
	}
	if records[1].Kind != recorder.RecordFrame || records[1].Frame.Direction != ryn.FrameIn {
		t.Fatalf("unexpected frame record: %+v", records[1])
	}
	if records[2].Kind != recorder.RecordEvent || !strings.Contains(records[2].Event.Text, ryn.RedactedPlaceholder) {
		t.Fatalf("unexpected event record: %+v", records[2])
	}
}

func TestRecorderRedactPayloadsMode(t *testing.T) {
	var buf bytes.Buffer
	w, err := recorder.NewWriter(&buf, recorder.Options{
		RedactPayloads: true,
		Header: &recorder.Header{
			SessionID: "sess-redacted",
			Provider:  ryn.ProviderClaude,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte("sensitive user prompt body")
	if err := w.RecordFrame(ryn.RawFrame{
		Direction: ryn.FrameOut,
		Payload:   payload,
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.RecordEvent(ryn.Event{
		Type:      ryn.EventToolStarted,
		ToolName:  "read_file",
		ToolInput: "/etc/secret/path",
		Text:      "private assistant text",
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	text := buf.String()
	for _, body := range []string{"sensitive user prompt body", "/etc/secret/path", "private assistant text"} {
		if strings.Contains(text, body) {
			t.Fatalf("payload body %q leaked in RedactPayloads mode", body)
		}
	}

	records, err := recorder.ReadAll(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(records))
	}
	if records[1].Frame.ByteLen != len(payload) {
		t.Fatalf("expected ByteLen=%d preserved, got %d", len(payload), records[1].Frame.ByteLen)
	}
	if string(records[1].Frame.Payload) != ryn.RedactPayloadSummary(len(payload)) {
		t.Fatalf("unexpected redacted frame payload: %q", string(records[1].Frame.Payload))
	}
	if records[2].Event.ToolName != "read_file" {
		t.Fatalf("expected metadata ToolName preserved, got %q", records[2].Event.ToolName)
	}
}

func TestRecorderLargeLineRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w, err := recorder.NewWriter(&buf, recorder.Options{})
	if err != nil {
		t.Fatal(err)
	}

	large := strings.Repeat("a", 200*1024)
	if err := w.RecordEvent(ryn.Event{
		Seq:  1,
		Type: ryn.EventTextDelta,
		Text: large,
	}); err != nil {
		t.Fatal(err)
	}

	records, err := recorder.ReadAll(&buf)
	if err != nil {
		t.Fatalf("ReadAll failed on >128KiB line: %v", err)
	}
	if len(records) != 1 || len(records[0].Event.Text) != len(large) {
		t.Fatalf("unexpected large line replay result")
	}
}
