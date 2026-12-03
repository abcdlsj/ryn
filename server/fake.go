package server

import (
	"github.com/abcdlsj/ryn"
	ryntest "github.com/abcdlsj/ryn/testing"
)

// FakeCapabilitiesFor returns the authentic capability profile for a provider
// in `--fake` mode so cross-language conformance tests can exercise both full
// capabilities and honest refusals (e.g., agy Compact=false, acp Steer/Isolation=false).
func FakeCapabilitiesFor(provider ryn.Provider) ryn.Capabilities {
	caps := ryntest.DefaultFakeCapabilities()
	switch provider {
	case ryn.ProviderAgy:
		caps.SystemPromptMode = ryn.SystemPromptAppend
		caps.Compact = false
	case ryn.ProviderACP:
		caps.SystemPromptMode = ryn.SystemPromptInlineFirstTurn
		caps.Steer = false
		caps.Compact = false
		caps.TokenUsage = false
		caps.ModelStrictCheck = false
		caps.Effort = false
		caps.Isolation = false
	}
	return caps
}

// NewDefaultFakeAdapter constructs a deterministic ryntest.FakeAdapter for provider
// suitable for `ryn serve --stdio --fake` and `ryn run --fake`.
func NewDefaultFakeAdapter(provider ryn.Provider) ryn.AdapterFactory {
	caps := FakeCapabilitiesFor(provider)
	turns := make([]ryntest.ScriptedTurn, 32)
	for i := range turns {
		t := ryntest.ScriptedTurn{
			Reasoning: "fake-reasoning",
			Events: []ryn.Event{
				{
					Type:       ryn.EventToolStarted,
					ToolCallID: "fake-tc-1",
					ToolName:   "fake_tool",
					ToolInput:  `{"action":"ping"}`,
				},
				{
					Type:       ryn.EventToolEnded,
					ToolCallID: "fake-tc-1",
					ToolName:   "fake_tool",
					DurationMs: 5,
				},
			},
			Text: "fake[" + string(provider) + "]: ok",
		}
		if caps.TokenUsage {
			t.Usage = ryn.Usage{
				InputTokens:         120,
				CachedInputTokens:   20,
				OutputTokens:        40,
				ContextWindowTokens: 128000,
				ContextRatio:        float64(140) / float64(128000),
			}
		}
		turns[i] = t
	}
	return ryntest.NewFakeAdapter(ryntest.FakeConfig{
		Provider:     provider,
		Capabilities: &caps,
		Model:        "fake-model",
		Turns:        turns,
	})
}

func buildFakeAdapters(custom func(ryn.Provider) ryn.AdapterFactory) map[ryn.Provider]ryn.AdapterFactory {
	out := make(map[ryn.Provider]ryn.AdapterFactory, len(ryn.KnownProviders()))
	for _, p := range ryn.KnownProviders() {
		if custom != nil {
			if f := custom(p); f != nil {
				out[p] = f
				continue
			}
		}
		out[p] = NewDefaultFakeAdapter(p)
	}
	return out
}
