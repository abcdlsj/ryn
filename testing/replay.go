package ryntest

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/recorder"
)

// ReplayOptions configures offline Flight Recorder replay.
type ReplayOptions struct {
	Observer   ryn.Observer
	Guardrails ryn.GuardrailsConfig
	OnEvent    func(ryn.Event)
	OnFrame    func(ryn.RawFrame)
}

// ReplayResult summarizes the replayed Flight Recorder session.
type ReplayResult struct {
	Header  *recorder.Header
	Frames  []ryn.RawFrame
	Events  []ryn.Event
	Turns   []ryn.TurnResult
	Metrics ryn.SessionMetrics
	Signals []ryn.GuardrailSignal
}

// Replay reads a Flight Recorder JSONL stream from r and replays all frames
// and events offline through MetricsCollector, GuardrailTracker, and Observer.
func Replay(ctx context.Context, r io.Reader, opts ReplayOptions) (*ReplayResult, error) {
	records, err := recorder.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return ReplayRecords(ctx, records, opts)
}

// ReplayFile loads a Flight Recorder .jsonl file at path and replays it offline.
func ReplayFile(ctx context.Context, path string, opts ReplayOptions) (*ReplayResult, error) {
	records, err := recorder.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ReplayRecords(ctx, records, opts)
}

// ReplayRecords replays parsed recorder.Record slices offline.
func ReplayRecords(ctx context.Context, records []recorder.Record, opts ReplayOptions) (*ReplayResult, error) {
	res := &ReplayResult{}

	var sessionID string
	var provider ryn.Provider
	var model string

	for _, rec := range records {
		if rec.Kind == recorder.RecordHeader && rec.Header != nil {
			h := *rec.Header
			res.Header = &h
			sessionID = h.SessionID
			provider = h.Provider
			model = h.Model
			break
		}
	}
	// Fallback metadata discovery from first event/frame if no header present.
	if sessionID == "" || provider == "" {
		for _, rec := range records {
			if rec.Event != nil {
				if sessionID == "" {
					sessionID = rec.Event.SessionID
				}
				if provider == "" {
					provider = rec.Event.Provider
				}
				if model == "" {
					model = rec.Event.Model
				}
				break
			}
		}
	}

	collector := ryn.NewMetricsCollector(sessionID, provider)
	guardrails := ryn.NewGuardrailTracker(opts.Guardrails)

	sessionInfo := ryn.SessionInfo{
		SessionID: sessionID,
		Provider:  provider,
		Model:     model,
	}
	if opts.Observer != nil {
		opts.Observer.OnSessionOpen(ctx, sessionInfo)
	}

	var curTurnID string
	var curText strings.Builder
	var curReasoning strings.Builder
	var curUsage ryn.Usage
	var curModel string
	inTurn := false

	finalizeTurn := func(ev ryn.Event) {
		tm := collector.EndTurn(ev.Timestamp, ev.StopReason, ev.ErrorCode)
		tr := ryn.TurnResult{
			SessionID:  sessionID,
			TurnID:     curTurnID,
			Provider:   provider,
			Model:      curModel,
			Text:       curText.String(),
			Reasoning:  curReasoning.String(),
			StopReason: tm.StopReason,
			Usage:      curUsage,
			Metrics:    tm,
		}
		res.Turns = append(res.Turns, tr)
		if opts.Observer != nil {
			var turnErr error
			if tm.ErrorCode != "" {
				turnErr = ryn.NewError(tm.ErrorCode, provider, "replay", ev.Message)
			}
			opts.Observer.OnTurnEnd(ctx, &tr, turnErr)
		}
		inTurn = false
		curTurnID = ""
		curText.Reset()
		curReasoning.Reset()
		curUsage = ryn.Usage{}
	}

	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch rec.Kind {
		case recorder.RecordFrame:
			if rec.Frame != nil {
				f := *rec.Frame
				res.Frames = append(res.Frames, f)
				if opts.OnFrame != nil {
					opts.OnFrame(f)
				}
			}
		case recorder.RecordEvent:
			if rec.Event == nil {
				continue
			}
			ev := *rec.Event
			res.Events = append(res.Events, ev)

			if ev.Type == ryn.EventTurnStarted {
				curTurnID = ev.TurnID
				curModel = ev.Model
				if curModel == "" {
					curModel = model
				}
				curText.Reset()
				curReasoning.Reset()
				curUsage = ryn.Usage{}
				inTurn = true
				guardrails.ResetTurn()
				collector.StartTurn(ev.TurnID, ev.Timestamp)
				if opts.Observer != nil {
					opts.Observer.OnTurnStart(ctx, ryn.TurnInfo{
						SessionID: sessionID,
						TurnID:    ev.TurnID,
						Provider:  provider,
						Model:     curModel,
					})
				}
			} else {
				collector.ObserveEvent(ev)
			}

			switch ev.Type {
			case ryn.EventTextDelta:
				curText.WriteString(ev.Text)
			case ryn.EventReasoningDelta:
				curReasoning.WriteString(ev.Text)
			case ryn.EventToolStarted:
				if sig := guardrails.OnToolCall(); sig != nil {
					res.Signals = append(res.Signals, *sig)
				}
			case ryn.EventUsage:
				if ev.Usage != nil {
					curUsage = *ev.Usage
					res.Signals = append(res.Signals, guardrails.OnUsage(*ev.Usage)...)
				}
			case ryn.EventTurnCompleted:
				if ev.Usage != nil {
					curUsage = *ev.Usage
				}
			}

			if opts.Observer != nil {
				opts.Observer.OnEvent(ctx, ev)
			}
			if opts.OnEvent != nil {
				opts.OnEvent(ev)
			}

			if ev.Type == ryn.EventTurnCompleted && inTurn {
				finalizeTurn(ev)
			}
		}
	}

	res.Metrics = collector.Snapshot()
	if opts.Observer != nil {
		opts.Observer.OnSessionClose(ctx, sessionInfo, res.Metrics)
	}
	return res, nil
}

// NewReplaySession converts Flight Recorder records into a scripted FakeSession,
// allowing downstream code expecting a ryn.Session to replay recorded turns offline.
func NewReplaySession(ctx context.Context, records []recorder.Record, cfg ryn.Config) (*FakeSession, error) {
	var provider ryn.Provider
	var model string
	var sessionID string
	for _, rec := range records {
		if rec.Kind == recorder.RecordHeader && rec.Header != nil {
			provider = rec.Header.Provider
			model = rec.Header.Model
			sessionID = rec.Header.SessionID
			break
		}
	}

	var turns []ScriptedTurn
	var current *ScriptedTurn
	var pendingFrames []ryn.RawFrame

	for _, rec := range records {
		switch rec.Kind {
		case recorder.RecordFrame:
			if rec.Frame != nil {
				if current != nil {
					current.RawFrames = append(current.RawFrames, *rec.Frame)
				} else {
					pendingFrames = append(pendingFrames, *rec.Frame)
				}
			}
		case recorder.RecordEvent:
			if rec.Event == nil {
				continue
			}
			ev := *rec.Event
			if provider == "" {
				provider = ev.Provider
			}
			if model == "" {
				model = ev.Model
			}
			if sessionID == "" {
				sessionID = ev.SessionID
			}

			switch ev.Type {
			case ryn.EventTurnStarted:
				t := ScriptedTurn{RawFrames: pendingFrames}
				pendingFrames = nil
				turns = append(turns, t)
				current = &turns[len(turns)-1]
			case ryn.EventTurnCompleted:
				if current != nil {
					current.StopReason = ev.StopReason
					if ev.Usage != nil {
						current.Usage = *ev.Usage
					}
					if ev.ErrorCode != "" {
						current.Err = ryn.NewError(ev.ErrorCode, provider, "replay", ev.Message)
					}
					current = nil
				}
			default:
				if current == nil {
					t := ScriptedTurn{RawFrames: pendingFrames}
					pendingFrames = nil
					turns = append(turns, t)
					current = &turns[len(turns)-1]
				}
				current.Events = append(current.Events, ev)
			}
		}
	}

	if len(turns) == 0 {
		return nil, fmt.Errorf("ryntest: recording contains no replayable turns")
	}

	return NewFakeSession(ctx, FakeConfig{
		Provider:  provider,
		Model:     model,
		SessionID: sessionID,
		Turns:     turns,
	}, cfg), nil
}
