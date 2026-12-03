package recorder

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/abcdlsj/ryn"
)

// FormatVersion is the Flight Recorder JSONL schema version.
const FormatVersion = 1

// RecordKind discriminates entries in a Flight Recorder .jsonl stream.
type RecordKind string

const (
	RecordHeader RecordKind = "header"
	RecordFrame  RecordKind = "frame"
	RecordEvent  RecordKind = "event"
)

// Header captures session-level metadata at the start of a recording.
type Header struct {
	Version        int          `json:"version"`
	SessionID      string       `json:"session_id,omitempty"`
	Provider       ryn.Provider `json:"provider,omitempty"`
	Model          string       `json:"model,omitempty"`
	RedactPayloads bool         `json:"redact_payloads,omitempty"`
	RecordedAt     time.Time    `json:"recorded_at"`
}

// Record is one JSONL line in a Flight Recorder file.
type Record struct {
	Kind      RecordKind    `json:"kind"`
	Timestamp time.Time     `json:"ts"`
	Header    *Header       `json:"header,omitempty"`
	Frame     *ryn.RawFrame `json:"frame,omitempty"`
	Event     *ryn.Event    `json:"event,omitempty"`
}

// Options configures Flight Recorder writing behavior.
type Options struct {
	// RedactPayloads replaces prompt/text/tool input/raw wire frame bodies with
	// length-only summaries while keeping structure and metadata intact.
	// Credential scrubbing is ALWAYS enabled regardless of this flag.
	RedactPayloads bool
	// Header optionally writes an initial metadata header record.
	Header *Header
}

// Writer implements ryn.Recorder by writing redacted JSONL records.
type Writer struct {
	mu             sync.Mutex
	w              io.Writer
	closer         io.Closer
	redactPayloads bool
	closed         bool
}

// NewWriter creates a Flight Recorder Writer backed by w.
// If opts.Header is non-nil, the header record is written immediately.
func NewWriter(w io.Writer, opts Options) (*Writer, error) {
	if w == nil {
		return nil, errors.New("recorder: writer must not be nil")
	}
	var closer io.Closer
	if c, ok := w.(io.Closer); ok {
		closer = c
	}
	rec := &Writer{
		w:              w,
		closer:         closer,
		redactPayloads: opts.RedactPayloads,
	}
	if opts.Header != nil {
		h := *opts.Header
		if h.Version == 0 {
			h.Version = FormatVersion
		}
		if h.RecordedAt.IsZero() {
			h.RecordedAt = time.Now().UTC()
		}
		h.RedactPayloads = opts.RedactPayloads
		if err := rec.writeRecord(Record{
			Kind:      RecordHeader,
			Timestamp: h.RecordedAt,
			Header:    &h,
		}); err != nil {
			return nil, err
		}
	}
	return rec, nil
}

// OpenFile creates (or truncates) path and returns a Flight Recorder Writer.
// Parent directories are created automatically.
func OpenFile(path string, opts Options) (*Writer, error) {
	if path == "" {
		return nil, errors.New("recorder: path is required")
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("recorder: mkdir %q: %w", dir, err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("recorder: open %q: %w", path, err)
	}
	w, err := NewWriter(f, opts)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return w, nil
}

// RecordFrame scrubs credentials (and optionally payload bodies) and writes a frame record.
func (w *Writer) RecordFrame(frame ryn.RawFrame) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("recorder: writer is closed")
	}

	sanitized := sanitizeFrame(frame, w.redactPayloads)
	ts := sanitized.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
		sanitized.Timestamp = ts
	}
	return w.writeRecord(Record{
		Kind:      RecordFrame,
		Timestamp: ts,
		Frame:     &sanitized,
	})
}

// RecordEvent scrubs credentials (and optionally payload bodies) and writes an event record.
func (w *Writer) RecordEvent(event ryn.Event) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("recorder: writer is closed")
	}

	sanitized := sanitizeEvent(event, w.redactPayloads)
	ts := sanitized.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
		sanitized.Timestamp = ts
	}
	return w.writeRecord(Record{
		Kind:      RecordEvent,
		Timestamp: ts,
		Event:     &sanitized,
	})
}

// Close closes the underlying writer if it implements io.Closer.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.closer != nil {
		return w.closer.Close()
	}
	return nil
}

func (w *Writer) writeRecord(rec Record) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("recorder: marshal record: %w", err)
	}
	data = append(data, '\n')
	if _, err := w.w.Write(data); err != nil {
		return fmt.Errorf("recorder: write record: %w", err)
	}
	return nil
}

func sanitizeFrame(frame ryn.RawFrame, redactPayloads bool) ryn.RawFrame {
	out := frame
	if out.ByteLen == 0 && len(frame.Payload) > 0 {
		out.ByteLen = len(frame.Payload)
	}
	if len(frame.Payload) > 0 {
		if redactPayloads {
			out.Payload = []byte(ryn.RedactPayloadSummary(out.ByteLen))
		} else {
			out.Payload = ryn.RedactBytes(frame.Payload)
		}
	}
	return out
}

func sanitizeEvent(ev ryn.Event, redactPayloads bool) ryn.Event {
	out := ev
	if ev.Usage != nil {
		u := *ev.Usage
		out.Usage = &u
	}
	if redactPayloads {
		if out.Text != "" {
			out.Text = ryn.RedactPayloadSummary(len(out.Text))
		}
		if out.ToolInput != "" {
			out.ToolInput = ryn.RedactPayloadSummary(len(out.ToolInput))
		}
	} else {
		out.Text = ryn.RedactText(out.Text)
		out.ToolInput = ryn.RedactText(out.ToolInput)
	}
	out.ToolError = ryn.RedactText(out.ToolError)
	out.Message = ryn.RedactText(out.Message)
	return out
}

// ReadAll reads all JSONL records from r, handling arbitrarily large lines.
func ReadAll(r io.Reader) ([]Record, error) {
	if r == nil {
		return nil, errors.New("recorder: reader must not be nil")
	}
	br := bufio.NewReaderSize(r, 64*1024)
	var records []Record
	lineNo := 0
	for {
		line, err := br.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("recorder: read line %d: %w", lineNo+1, err)
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			lineNo++
			var rec Record
			if uErr := json.Unmarshal(trimmed, &rec); uErr != nil {
				return nil, fmt.Errorf("recorder: decode line %d: %w", lineNo, uErr)
			}
			records = append(records, rec)
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return records, nil
}

// ReadFile reads all JSONL records from a Flight Recorder file at path.
func ReadFile(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("recorder: open %q: %w", path, err)
	}
	defer f.Close()
	return ReadAll(f)
}
