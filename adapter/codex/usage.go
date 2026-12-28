package codex

import "github.com/abcdlsj/ryn"

type usageNotification struct {
	ThreadID   string      `json:"threadId"`
	TurnID     string      `json:"turnId"`
	TokenUsage threadUsage `json:"tokenUsage"`
}

type threadUsage struct {
	Last   tokenCounts  `json:"last"`
	Total  *tokenCounts `json:"total"`
	Window int64        `json:"modelContextWindow"`
}

type tokenCounts struct {
	Input     int64 `json:"inputTokens"`
	Cached    int64 `json:"cachedInputTokens"`
	Written   int64 `json:"cacheWriteInputTokens"`
	Output    int64 `json:"outputTokens"`
	Reasoning int64 `json:"reasoningOutputTokens"`
	Total     int64 `json:"totalTokens"`
}

type turnTokens struct {
	usage    ryn.Usage
	previous *tokenCounts
}

// Codex can repeat the previous request on rate-limit updates or steering.
// Start with last on resume, then use thread deltas to include coalesced updates.
func (t *turnTokens) update(n threadUsage, prior *tokenCounts) bool {
	c := n.Last
	if n.Total != nil {
		if prior != nil && n.Total.Input == prior.Input && n.Total.Output == prior.Output {
			return false
		}
		if prev := t.previous; prev != nil {
			if n.Total.Input < prev.Input || n.Total.Output < prev.Output {
				return false
			}
			c = tokenCounts{
				Input:     n.Total.Input - prev.Input,
				Cached:    n.Total.Cached - prev.Cached,
				Written:   n.Total.Written - prev.Written,
				Output:    n.Total.Output - prev.Output,
				Reasoning: n.Total.Reasoning - prev.Reasoning,
			}
		}
	}
	if c.Input < 0 || c.Output < 0 || (c.Input == 0 && c.Output == 0) {
		return false
	}
	t.previous = n.Total
	// Codex input includes cache hits. ryn exposes those separately.
	cached := min(c.Input, max(0, c.Cached))
	written := min(c.Input-cached, max(0, c.Written))
	u := &t.usage
	u.InputTokens += c.Input - cached - written
	u.CachedInputTokens += cached + written
	u.CacheWriteInputTokens += written
	u.OutputTokens += c.Output
	u.ReasoningTokens += max(0, c.Reasoning)
	u.ContextTokens = n.Last.Total
	if u.ContextTokens <= 0 {
		u.ContextTokens = n.Last.Input + n.Last.Output
	}
	if n.Window > 0 {
		u.ContextWindowTokens = n.Window
	}
	if u.ContextWindowTokens > 0 {
		u.ContextRatio = float64(u.ContextTokens) / float64(u.ContextWindowTokens)
	}
	return true
}
