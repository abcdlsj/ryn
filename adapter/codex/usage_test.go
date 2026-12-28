package codex

import "testing"

func TestUsageAcrossCoalescedNotifications(t *testing.T) {
	var tokens turnTokens
	first := tokenCounts{Input: 100, Cached: 60, Written: 10, Output: 20}
	total := tokenCounts{Input: 850, Cached: 660, Written: 90, Output: 100}
	last := tokenCounts{Input: 350, Cached: 300, Output: 35}
	if !tokens.update(threadUsage{Last: first, Total: &first}, nil) ||
		!tokens.update(threadUsage{Last: last, Total: &total}, &first) ||
		tokens.update(threadUsage{Last: first, Total: &first}, &total) {
		t.Fatal("unexpected update")
	}
	got := tokens.usage
	if got.InputTokens != 100 || got.CachedInputTokens != 750 || got.CacheWriteInputTokens != 90 || got.OutputTokens != 100 || got.ContextTokens != 385 || got.ContextRatio != 0 {
		t.Fatalf("usage %+v", got)
	}
}
