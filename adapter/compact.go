package adapter

import (
	"context"
	"time"
)

// CompactContext bounds a Compact call. A caller deadline wins, so callers compacting a large
// context can allow longer than the adapter default; without one, def applies.
func CompactContext(ctx context.Context, def time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, def)
}
