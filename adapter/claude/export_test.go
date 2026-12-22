package claude

import "time"

// SetBackgroundWaitForTest shortens the background follow-up timers and returns a restore func.
func SetBackgroundWaitForTest(limit, grace time.Duration) func() {
	prevLimit, prevGrace := backgroundWaitLimit, followUpGrace
	backgroundWaitLimit, followUpGrace = limit, grace
	return func() { backgroundWaitLimit, followUpGrace = prevLimit, prevGrace }
}
